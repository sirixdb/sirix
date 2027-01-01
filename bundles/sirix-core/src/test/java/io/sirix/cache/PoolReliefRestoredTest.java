/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.Databases;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * The page pool asks the manager that registered last. A test that leaves its own manager there
 * turns the eviction of the process off, and a much later test runs out of frames.
 */
@ExtendWith(PoolReliefRestored.class)
@ResourceLock("FrameSlotAllocator.pressureListener")
final class PoolReliefRestoredTest {

  @Test
  void afterATestTheManagerOfTheProcessAnswersAgain() {
    assertNotNull(Databases.getGlobalBufferManager());
    final FrameSlotAllocator.PressureListener frames = FrameSlotAllocator.pressureListener();
    final CompactImagePool.Relief images = CompactImagePool.engineRelief();
    final PoolReliefRestored restored = new PoolReliefRestored();
    restored.remember();
    try (BufferManagerImpl own = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 4, 4, 4)) {
      assertNotNull(own);
      assertNotSame(frames, FrameSlotAllocator.pressureListener());
    }
    restored.giveBack();
    assertSame(frames, FrameSlotAllocator.pressureListener());
    assertSame(images, CompactImagePool.engineRelief());
  }

  @Test
  void everyTestThatBuildsAManagerGivesThePoolBack() throws IOException {
    final Path tests = Path.of("src", "test", "java").toAbsolutePath();
    try (Stream<Path> files = Files.walk(tests)) {
      final List<String> keepingIt = files.filter(file -> file.toString().endsWith(".java"))
                                          .filter(PoolReliefRestoredTest::keepsThePool)
                                          .map(file -> tests.relativize(file).toString())
                                          .sorted()
                                          .toList();
      assertEquals(List.of(), keepingIt, "these build a manager without @ExtendWith(PoolReliefRestored.class)");
    }
  }

  private static boolean keepsThePool(final Path file) {
    try {
      final String source = Files.readString(file);
      return source.contains("new BufferManagerImpl(") && !source.contains("PoolReliefRestored.class")
          && !(source.contains("setPressureListener(previous") && source.contains("setEngineRelief(previous"));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
