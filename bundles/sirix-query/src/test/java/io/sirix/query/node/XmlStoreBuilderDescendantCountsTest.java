package io.sirix.query.node;

import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlResourceSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The store builder's two settings that depend on each other (CONF-110): node hashes require
 * descendant counts, so {@link BasicXmlDBStore.Builder#build()} refuses {@link HashType#ROLLING}
 * together with {@code descendantCounts(false)} and builds every other pair.
 */
final class XmlStoreBuilderDescendantCountsTest {
  @TempDir
  Path directory;

  /**
   * The refusal belongs to {@code build()}: a store that could only fail at its first creation would
   * by then have created the database it was asked for, or removed the one it was asked to replace.
   */
  @Test
  void buildRefusesNodeHashesWithoutDescendantCounts() {
    final Path location = directory.resolve("refused");
    for (final boolean hashesFirst : new boolean[] {true, false}) {
      final BasicXmlDBStore.Builder builder = hashesFirst
          ? BasicXmlDBStore.newBuilder().location(location).hashType(HashType.ROLLING).descendantCounts(false)
          : BasicXmlDBStore.newBuilder().location(location).descendantCounts(false).hashType(HashType.ROLLING);
      final IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, builder::build);
      assertTrue(refused.getMessage().contains("descendantCounts"), refused.getMessage());
      assertTrue(refused.getMessage().contains("hashKind") || refused.getMessage().contains("hashType"),
          refused.getMessage());
    }
    assertFalse(Files.exists(location), "a refused builder creates nothing");
  }

  /** Every legal pair builds, and the resources the store creates get exactly that pair. */
  @Test
  void everyOtherPairBuildsAndReachesTheCreatedResource() {
    final Object[][] pairs = {{HashType.NONE, true}, {HashType.NONE, false}, {HashType.ROLLING, true}};
    for (final Object[] pair : pairs) {
      final HashType hashType = (HashType) pair[0];
      final boolean descendantCounts = (boolean) pair[1];
      final Path location = directory.resolve(hashType + "-" + descendantCounts);
      try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder()
                                                        .location(location)
                                                        .hashType(hashType)
                                                        .descendantCounts(descendantCounts)
                                                        .build()) {
        final XmlDBCollection collection = store.create("collection", new DocumentParser("<a><b/></a>"));
        try (final XmlResourceSession session = collection.getDatabase().beginResourceSession("resource1")) {
          final ResourceConfiguration configuration = session.getResourceConfig();
          assertEquals(hashType, configuration.hashType);
          assertEquals(descendantCounts, configuration.hasDescendantCounts());
        }
      }
    }
  }
}
