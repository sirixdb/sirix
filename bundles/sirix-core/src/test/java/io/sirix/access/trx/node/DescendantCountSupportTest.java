/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-110 and JAPI-112 at the one place every creation surface asks: node hashes without
 * descendant counts are the only refused pair of the two settings, the refusal names both, and a
 * read on a resource without counts is refused with a message that names the resource and the
 * setting.
 *
 * <p>
 * The query functions, the REST server and the command line call these methods before they create
 * anything, so the check here is the one their refusals come from.
 */
final class DescendantCountSupportTest {

  @ParameterizedTest(name = "hashKind={0} descendantCounts={1}")
  @CsvSource({"NONE,true", "NONE,false", "ROLLING,true"})
  @DisplayName("CONF-110: the three legal pairs of hash kind and descendantCounts are accepted")
  void legalPairsAreAccepted(final HashType hashKind, final boolean descendantCounts) {
    assertNull(DescendantCountSupport.refusedCombination(hashKind, descendantCounts));
    assertDoesNotThrow(() -> DescendantCountSupport.requireCountsWithHashes(hashKind, descendantCounts));
  }

  @Test
  @DisplayName("CONF-110: ROLLING without descendantCounts is refused with IllegalArgumentException naming both settings")
  void hashesWithoutCountsAreRefused() {
    final String message = DescendantCountSupport.refusedCombination(HashType.ROLLING, false);
    final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
        () -> DescendantCountSupport.requireCountsWithHashes(HashType.ROLLING, false));

    assertEquals(message, refusal.getMessage());
    assertTrue(message.contains("descendantCounts"), message);
    assertTrue(message.contains("hashKind"), message);
    assertTrue(message.contains("ROLLING"), message);
  }

  @Test
  @DisplayName("JAPI-112: the read refusal names the resource and the setting it was created with")
  void theReadRefusalNamesTheResource() {
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder("orders").descendantCounts(false).build();

    final UnsupportedOperationException refusal = DescendantCountSupport.refusal(configuration);

    assertTrue(refusal.getMessage().contains("'orders'"), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("descendantCounts = false"), refusal.getMessage());
  }
}
