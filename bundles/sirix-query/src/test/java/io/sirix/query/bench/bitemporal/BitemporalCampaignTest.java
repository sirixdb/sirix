package io.sirix.query.bench.bitemporal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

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
  @DisabledOnOs(value = OS.WINDOWS,
      disabledReason = "the default root is a path of Linux and macOS; on Windows a campaign names its root")
  void theDefaultRootHoldsTheCampaign() {
    assertEquals(Path.of("/var/tmp/sirix-bitemporal/events"),
        BitemporalCampaign.requireInside(Path.of("/var/tmp/sirix-bitemporal/run/../events"), "path"));
    refused("/var/tmp/sirix-bitemporal-other/events");
    refused("/var/tmp/sirix-bitemporal/../events");
    refused("events");
  }

  @Test
  void aNamedRootReplacesTheDefaultOne() {
    // Below the root of the working directory, so that the named root is absolute on every system.
    final Path kit = Path.of("").toAbsolutePath().getRoot().resolve("data").resolve("kit");
    System.setProperty(PROPERTY, kit.resolve(".").resolve("run").toString());
    final Path inside = kit.resolve("run").resolve("sh1");
    assertEquals(inside, BitemporalCampaign.requireInside(inside, "path"));
    refused("/var/tmp/sirix-bitemporal/events");
    refused(kit.toString());
  }

  @Test
  void aRootThatWouldAllowEverythingIsRefused() {
    for (final String root : new String[] {"/", "/data/..", "data", ""}) {
      System.setProperty(PROPERTY, root);
      refused("/data/kit");
    }
  }
}
