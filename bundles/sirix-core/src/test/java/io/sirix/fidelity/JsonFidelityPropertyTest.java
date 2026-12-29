/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.fidelity;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import io.sirix.access.Databases;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import java.nio.file.Files;
import java.nio.file.Path;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;

/**
 * Random calls on a JSON resource with random settings against a document kept outside the store
 * (TXN-921). After every commit and after every reopen each revision holds what was given, or the
 * call had failed and changed nothing. A history is its seed; {@link HistoryMain} runs one of them
 * again and prints its calls.
 */
final class JsonFidelityPropertyTest {

  private static final int CALLS = 25;

  /**
   * One text or name in so many has half a surrogate pair or, for XML, another char that XML does not
   * allow.
   */
  private static final int ONE_BAD_IN = 5;

  @Property(tries = 40, shrinking = ShrinkingMode.OFF)
  @Verifies("TXN-921")
  void whatIsReadIsWhatWasGiven(@ForAll final long seed) throws Exception {
    final Path store = Files.createTempDirectory("fidelity");
    try (final JsonHistory history = new JsonHistory(store.resolve("store"), seed, ONE_BAD_IN)) {
      assertDoesNotThrow(() -> history.run(CALLS), () -> "seed " + seed + ": " + String.join("\n", history.log));
    } finally {
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(store);
    }
  }

  /** The store finds the edits between two documents itself; the result is the second document. */
  @Property(tries = 20, shrinking = ShrinkingMode.OFF)
  @Verifies("TXN-921")
  void anImportedDocumentIsTheOneGiven(@ForAll final long seed) throws Exception {
    final Path store = Files.createTempDirectory("fidelity");
    try (final JsonImportHistory history = new JsonImportHistory(store, seed)) {
      assertDoesNotThrow(() -> history.run(4), () -> "seed " + seed + ": " + String.join("\n", history.log));
    } finally {
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(store);
    }
  }
}
