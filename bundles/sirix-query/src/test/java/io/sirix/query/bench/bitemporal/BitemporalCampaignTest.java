package io.sirix.query.bench.bitemporal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Nothing of a Supply History 1 campaign is read or written outside of its directory. */
final class BitemporalCampaignTest {
  private static final String PROPERTY = "sirix.bitemporal.root";

  @AfterEach
  void forgetTheRoot() {
    System.clearProperty(PROPERTY);
  }

  private static void refused(final String path) {
    final var pathValue = Path.of(path);
    assertThrows(IllegalArgumentException.class, () -> BitemporalCampaign.requireInside(pathValue, "path"), path);
  }

  @Test
  void theDefaultRootHoldsTheCampaign() {
    assertEquals(Path.of("/var/tmp/sirix-bitemporal/events"),
        BitemporalCampaign.requireInside(Path.of("/var/tmp/sirix-bitemporal/run/../events"), "path"));
    refused("/var/tmp/sirix-bitemporal-other/events");
    refused("/var/tmp/sirix-bitemporal/../events");
    refused("events");
  }

  @Test
  void aNamedRootReplacesTheDefaultOne() {
    System.setProperty(PROPERTY, "/data/kit/./run");
    assertEquals(Path.of("/data/kit/run/sh1"), BitemporalCampaign.requireInside(Path.of("/data/kit/run/sh1"), "path"));
    refused("/var/tmp/sirix-bitemporal/events");
    refused("/data/kit");
  }

  @Test
  void aRootThatWouldAllowEverythingIsRefused() {
    for (final String root : new String[] {"/", "/data/..", "data", ""}) {
      System.setProperty(PROPERTY, root);
      refused("/data/kit");
    }
  }
}
