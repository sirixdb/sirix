/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.fidelity;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import io.sirix.access.Databases;
import io.sirix.page.ForcedForms;
import io.sirix.page.FragmentForms;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import java.nio.file.Files;
import java.nio.file.Path;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;

/**
 * Random calls on a XML resource with random settings against a document kept outside the store
 * (TXN-921). After every commit and after every reopen each revision holds what was given, or the
 * call had failed and changed nothing. A history is its seed; {@link HistoryMain} runs one of them
 * again and prints its calls.
 */
final class XmlFidelityPropertyTest {

  private static final int CALLS = 25;

  /**
   * One text or name in so many has half a surrogate pair or, for XML, another char that XML does not
   * allow.
   */
  private static final int ONE_BAD_IN = 5;

  @Property(tries = 40, shrinking = ShrinkingMode.OFF)
  @Verifies("TXN-921")
  void whatIsReadIsWhatWasGiven(@ForAll final long seed) throws Exception {
    requireWhatWasGiven(seed);
  }

  /** The same from fragments in the row form and in the slotted form (FMT-260, FMT-272). */
  @Property(tries = 60, shrinking = ShrinkingMode.OFF)
  @Verifies("TXN-921")
  @Verifies("FMT-272")
  void whatIsReadFromRowsIsWhatWasGiven(@ForAll final long seed) throws Exception {
    final FragmentForms[] forms = FragmentForms.values();
    try (ForcedForms _ = forms[1 + Math.floorMod(seed, forms.length - 1)].force()) {
      requireWhatWasGiven(seed);
    }
  }

  private static void requireWhatWasGiven(final long seed) throws Exception {
    final Path store = Files.createTempDirectory("fidelity");
    try (final XmlHistory history = new XmlHistory(store.resolve("store"), seed, ONE_BAD_IN)) {
      assertDoesNotThrow(() -> history.run(CALLS), () -> "seed " + seed + ": " + String.join("\n", history.log));
    } finally {
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(store);
    }
  }
}
