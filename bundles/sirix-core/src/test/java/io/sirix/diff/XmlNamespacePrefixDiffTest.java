package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("QRY-901")
final class XmlNamespacePrefixDiffTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(HashType.class)
  void namespacePrefixOnlyRenameIsAnUpdateInBothDirections(final HashType hashes) {
    final Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final long namespace;
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").hashType(hashes).build());
      try (final var session = database.beginResourceSession("r"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r xmlns:p='urn:x'/>"));
        assertTrue(writer.moveToNamespace(0));
        namespace = writer.getNodeKey();
        writer.setName(new QNm("urn:x", "q", ""));
        writer.commit();
        writer.commit();
      }
    }
    try (final var database = Databases.openXmlDatabase(path); final var session = database.beginResourceSession("r")) {
      for (final boolean reverse : new boolean[] {false, true}) {
        final List<DiffType> events = new ArrayList<>();
        final DiffObserver observer = new DiffObserver() {
          @Override
          public void diffListener(final DiffType type, final long newKey, final long oldKey, final DiffDepth depth) {
            if (newKey == namespace && oldKey == namespace) {
              events.add(type);
            }
          }

          @Override
          public void diffDone() {}
        };
        DiffFactory.invokeFullXmlDiff(new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, reverse
            ? 1
            : 2,
            reverse
                ? 2
                : 1,
            hashes == HashType.NONE
                ? DiffOptimized.NO
                : DiffOptimized.HASHED,
            Set.of(observer)));
        assertEquals(List.of(DiffType.UPDATED), events);
        events.clear();
        DiffFactory.invokeFullXmlDiff(new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, 3, 2,
            hashes == HashType.NONE
                ? DiffOptimized.NO
                : DiffOptimized.HASHED,
            Set.of(observer)));
        assertTrue(events.stream().allMatch(type -> type == DiffType.SAME || type == DiffType.SAMEHASH));
      }
    }
  }
}
