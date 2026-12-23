package io.sirix.access.trx.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class XmlSiblingRevisionTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"NONE,true,false", "NONE,false,false", "ROLLING,true,false", "ROLLING,false,false", "NONE,true,true",
      "NONE,false,true", "ROLLING,true,true", "ROLLING,false,true"})
  void interiorRelinksPreserveCommittedAndHistoricalChains(final HashType hash, final boolean counts,
      final boolean removal) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    final long right = removal
        ? 4
        : 3;
    final long middle = removal
        ? 3
        : 4;
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").hashType(hash).storeChildCount(counts).build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(removal
              ? "<r><a/><x/><b/></r>"
              : "<r><a/><b/></r>"), XmlNodeTrx.Commit.No);
          writer.commit();
          assertTrue(writer.moveTo(removal
              ? middle
              : 2));
          if (removal) {
            writer.remove();
          } else {
            writer.insertElementAsRightSibling(new QNm("x"));
            assertEquals(middle, writer.getNodeKey());
          }
          writer.commit();
        }
        assertSnapshots(session, right, middle, removal, hash);
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openXmlDatabase(directory);
        final var session = database.beginResourceSession("res")) {
      assertSnapshots(session, right, middle, removal, hash);
    }
  }

  private static void assertSnapshots(final XmlResourceSession session, final long right, final long middle,
      final boolean removal, final HashType hash) {
    try (final var original = session.beginNodeReadOnlyTrx(1); final var changed = session.beginNodeReadOnlyTrx(2)) {
      assertNode(original, 2, 1, -1, -1, removal
          ? middle
          : right);
      assertNode(original, right, 1, -1, removal
          ? middle
          : 2, -1);
      if (removal) {
        assertNode(original, middle, 1, -1, 2, right);
        assertFalse(changed.moveTo(middle));
      } else {
        assertFalse(original.moveTo(middle));
        assertNode(changed, middle, 2, -1, 2, right);
      }
      assertNode(changed, 2, 2, 1, -1, removal
          ? right
          : middle);
      assertNode(changed, right, 2, 1, removal
          ? 2
          : middle, -1);
      assertTrue(changed.moveTo(1));
      assertEquals(2, changed.getLastModifiedRevisionNumber());
      assertEquals(1, changed.getPreviousRevisionNumber());
      assertTrue(changed.moveTo(0));
      assertEquals(0, changed.getLastModifiedRevisionNumber());
      assertEquals(0, changed.getPreviousRevisionNumber());
      if (hash == HashType.ROLLING) {
        assertStoredHashesEqualFullRehash(
            key -> original.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
            "TXN-909 historical snapshot before the interior relink");
        assertStoredHashesEqualFullRehash(
            key -> changed.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
            "TXN-909 committed interior relink");
      }
    }
  }

  private static void assertNode(final XmlNodeReadOnlyTrx reader, final long key, final int modified,
      final int previous, final long left, final long right) {
    assertTrue(reader.moveTo(key));
    assertEquals(modified, reader.getLastModifiedRevisionNumber(), "VER-206 last for " + key);
    assertEquals(previous, reader.getPreviousRevisionNumber(), "VER-206 predecessor for " + key);
    assertEquals(1, reader.getParentKey());
    assertEquals(left, reader.getLeftSiblingKey());
    assertEquals(right, reader.getRightSiblingKey());
  }
}
