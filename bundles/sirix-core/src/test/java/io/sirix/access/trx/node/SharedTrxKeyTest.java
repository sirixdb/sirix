package io.sirix.access.trx.node;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-404: a reader is found again by its own thread, for its revision of the same history. */
@Verifies("TXN-404")
final class SharedTrxKeyTest {

  private static final long HISTORY = 7_654_321_987_654_321L;

  @Test
  @DisplayName("each part tells two keys apart, also where their hashes are the same")
  void eachPartCounts() {
    final SharedTrxKey key = new SharedTrxKey(1, 31, HISTORY);
    assertEquals(key, new SharedTrxKey(1, 31, HISTORY));
    assertEquals(key.hashCode(), new SharedTrxKey(1, 31, HISTORY).hashCode());
    assertNotEquals(key, new SharedTrxKey(2, 31, HISTORY));
    assertNotEquals(key, new SharedTrxKey(1, 32, HISTORY));
    assertNotEquals(key, new SharedTrxKey(1, 31, HISTORY + 1));
    assertNotEquals(key, null);

    final SharedTrxKey sameHash = new SharedTrxKey(2, 0, HISTORY);
    assertEquals(key.hashCode(), sameHash.hashCode(), "the premise of the next line");
    assertNotEquals(key, sameHash);
  }

  @Test
  @DisplayName("the keys of 64 threads and 100 revisions share a hash by four at the most")
  void theHashesSpread() {
    final Map<Integer, Integer> keysOfHash = new HashMap<>();
    for (int thread = 1; thread <= 64; thread++) {
      for (int revision = 1; revision <= 100; revision++) {
        keysOfHash.merge(new SharedTrxKey(thread, revision, HISTORY).hashCode(), 1, Integer::sum);
      }
    }
    final int most = Collections.max(keysOfHash.values());
    assertTrue(most <= 4, () -> most + " keys with one hash");
  }
}
