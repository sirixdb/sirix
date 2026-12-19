package io.sirix.index.interval;

import io.sirix.settings.Constants;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class ValidTimeIntervalIndexFactoryTest {
  @Test
  void pairedRootsOccupyDisjointHalvesOfTheIndexPage() {
    final int capacity = Constants.INP_REFERENCE_COUNT / 2;
    assertEquals(Constants.INP_REFERENCE_COUNT - 1, ValidTimeIntervalIndexFactory.metadataIndex(0));
    assertEquals(capacity, ValidTimeIntervalIndexFactory.metadataIndex(capacity - 1));
    assertThrows(IllegalArgumentException.class, () -> ValidTimeIntervalIndexFactory.metadataIndex(-1));
    assertThrows(IllegalArgumentException.class, () -> ValidTimeIntervalIndexFactory.metadataIndex(capacity));
  }
}
