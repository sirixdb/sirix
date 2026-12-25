/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-901: a node is replaced by a node under the same parent. Two nodes were taken for a
 * replacement as soon as the same node stood to the right of both, also when that neighbour had
 * moved to another parent.
 */
@Verifies("QRY-901")
final class XmlMovedNeighbourDiffTest {

  private static final long A = 2;

  private static final long B = 3;

  private static final long C = 4;

  private static final long X = 5;

  @TempDir
  Path directory;

  private record Difference(DiffType type, long key) {
  }

  private static final class Reported implements DiffObserver {
    private final Set<Difference> differences = new HashSet<>();

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      switch (diffType) {
        case SAME, SAMEHASH -> {
          // Equal nodes are no difference.
        }
        case DELETED, REPLACEDOLD -> differences.add(new Difference(diffType, oldNodeKey));
        default -> differences.add(new Difference(diffType, newNodeKey));
      }
    }

    @Override
    public void diffDone() {
      // The diff is invoked synchronously.
    }
  }

  @ParameterizedTest(name = "{0} moved={1}")
  @CsvSource({"NONE,true", "ROLLING,true", "NONE,false", "ROLLING,false"})
  void aNodeIsReplacedUnderTheSameParentOnly(final HashType hashes, final boolean moved) {
    final Path path = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").hashType(hashes).build());
      try (final XmlResourceSession session = database.beginResourceSession("resource")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><a/><b/><c/></r>"));
          if (moved) {
            writer.moveTo(A);
            writer.moveSubtreeToFirstChild(C);
          }
          writer.moveTo(C);
          writer.insertElementAsLeftSibling(new QNm("x"));
          writer.moveTo(B);
          writer.remove();
          writer.commit();
        }
        final Set<Difference> expected = moved
            ? Set.of(new Difference(DiffType.INSERTED, X), new Difference(DiffType.INSERTED, C),
                new Difference(DiffType.DELETED, B), new Difference(DiffType.DELETED, C))
            : Set.of(new Difference(DiffType.REPLACEDNEW, X), new Difference(DiffType.REPLACEDOLD, B));
        for (final boolean full : new boolean[] {true, false}) {
          final Reported reported = new Reported();
          final var builder = new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, 2, 1,
              hashes == HashType.NONE
                  ? DiffOptimized.NO
                  : DiffOptimized.HASHED,
              Set.of(reported));
          if (full) {
            DiffFactory.invokeFullXmlDiff(builder);
          } else {
            DiffFactory.invokeStructuralXmlDiff(builder);
          }
          assertEquals(expected, reported.differences, "full=" + full);
        }
      }
    }
  }
}
