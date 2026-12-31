/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-265: the accounts of the shapes, by hash, against sums. */
@Verifies("FMT-265")
final class ShapeCreditsTest {

  /** The low bits choose the four places of an account, those from bit 24 on tell it from others. */
  private static long hash(final int places, final int shape) {
    return (long) shape << 24 | places;
  }

  @Test
  void anAccountGrowsWithEachPaymentWhereverItIs() {
    final ShapeCredits credits = new ShapeCredits();
    for (int round = 1; round <= 3; round++) {
      for (int places = 0; places < 2_048; places++) {
        for (int shape = 0; shape < 4; shape++) {
          credits.add(hash(places, shape), 10 + shape);
        }
      }
      for (int places = 0; places < 2_048; places++) {
        for (int shape = 0; shape < 4; shape++) {
          assertEquals(100 - round * (10 + shape), credits.missing(hash(places, shape), 100));
        }
      }
    }
  }

  /** Also in the first of all places, and for a hash that looks like an empty place. */
  @Test
  void aShapeHasAnAccountFromItsFirstPaymentOn() {
    final ShapeCredits credits = new ShapeCredits();
    assertFalse(credits.has(hash(0, 0)));
    credits.add(hash(2_047, 9), 1);
    for (int places = 0; places < 2_048; places++) {
      for (int shape = 0; shape < 4; shape++) {
        assertFalse(credits.has(hash(places, shape)), places + ", " + shape);
        credits.add(hash(places, shape), 1);
        assertTrue(credits.has(hash(places, shape)), places + ", " + shape);
      }
    }
  }

  @Test
  void anAccountIsForOneShapeWhateverItsHashIs() {
    final ShapeCredits credits = new ShapeCredits();
    credits.add(hash(7, -1), 60);
    assertEquals(40, credits.missing(hash(7, -1), 100));
    for (int bit = 24; bit < 64; bit++) {
      assertEquals(100, credits.missing(hash(7, -1) ^ 1L << bit, 100), "bit " + bit);
    }
    assertEquals(0, credits.missing(hash(7, -1), 60));
    assertEquals(0, credits.missing(hash(7, -1), 59));
  }

  @Test
  void theSmallestAccountGivesWayAndOfEqualOnesTheFirst() {
    final ShapeCredits credits = new ShapeCredits();
    final int[] paid = {30, 20, 40, 20};
    for (int shape = 0; shape < 4; shape++) {
      credits.add(hash(5, shape), paid[shape]);
    }
    credits.add(hash(5, 4), 25);
    final int[] missing = {70, 100, 60, 80, 75};
    for (int shape = 0; shape < 5; shape++) {
      assertEquals(missing[shape], credits.missing(hash(5, shape), 100), "shape " + shape);
    }
  }

  /** Also when the hash of the first one looks like an empty place. */
  @Test
  void ofFourEqualAccountsTheFirstGivesWay() {
    final ShapeCredits credits = new ShapeCredits();
    for (int shape = 0; shape < 5; shape++) {
      credits.add(hash(9, shape), 10);
    }
    assertEquals(100, credits.missing(hash(9, 0), 100));
    for (int shape = 1; shape < 5; shape++) {
      assertEquals(90, credits.missing(hash(9, shape), 100), "shape " + shape);
    }
  }

  @Test
  void anAccountDoesNotOverflow() {
    final ShapeCredits credits = new ShapeCredits();
    for (int i = 0; i < 5; i++) {
      credits.add(hash(3, 1), 1 << 23);
    }
    assertEquals(0, credits.missing(hash(3, 1), (1 << 24) - 1));
    assertEquals(1, credits.missing(hash(3, 1), 1 << 24));
    assertEquals(100, credits.missing(hash(3, 2), 100));
  }
}
