/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-271: which form is made first may follow from what earlier pages became. The guess is what keeps a store whose
 * full pages stay slotted, and whose fragments become rows, from making pages in both forms.
 */
@Verifies("FMT-271")
final class DocumentPageFormsTest {

  @Test
  void aPageIsExpectedToTakeTheFormOfTheLastOneOfItsSize() {
    final Guess guess = new Guess();
    assertTrue(guess.rowsFirst(1_000));
    guess.learn(1_000, false);
    assertFalse(guess.rowsFirst(1_000));
    assertFalse(guess.rowsFirst(700), "a page of about the same size");
    guess.learn(600, true);
    assertTrue(guess.rowsFirst(1_000));
    guess.learn(600, true);
    assertTrue(guess.rowsFirst(1_000), "the same again changes nothing");
  }

  @Test
  void aFullPageSaysNothingAboutAFragment() {
    for (int full = 1; full <= 1_024; full <<= 1) {
      final Guess guess = new Guess();
      guess.learn(full, false);
      for (int other = 1; other <= 1_024; other <<= 1) {
        assertTrue(guess.rowsFirst(other) == (other != full), full + " records, and " + other);
      }
    }
  }
}
