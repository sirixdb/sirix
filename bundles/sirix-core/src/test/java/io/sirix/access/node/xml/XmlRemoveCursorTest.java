package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Fixed;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-317: a removal leaves the cursor on the former right sibling, else on the former left one,
 * else on the former parent, whatever the transaction did to the node before.
 */
@Verifies("JAPI-317")
final class XmlRemoveCursorTest {

  private static final String DOCUMENT =
      "<r><only><child><leaf/></child></only><x><!--c--><y k='v'><z/>t</y>u<?p i?></x><e/>v<f/>w</r>";
  private static final QNm RENAMED = new QNm("renamed");
  private static final long NONE = Fixed.NULL_NODE_KEY.getStandardProperty();

  @TempDir
  Path directory;

  /** Every node of the document is removed once, in a transaction that changed its record before. */
  @ParameterizedTest
  @EnumSource(HashType.class)
  void aRemovalEndsBesideOrAboveTheRemovedNode(final HashType hashes) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("db"))) {
      database.createResource(ResourceConfiguration.newBuilder("r").hashType(hashes).build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        new XmlShredder.Builder(writer, XmlShredder.createStringReader(DOCUMENT),
            InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
        final List<Long> nodes = structuralNodes(writer);
        assertEquals(15, nodes.size());
        for (final long node : nodes) {
          for (final boolean changed : new boolean[] {false, true}) {
            assertCursorAfterRemoval(writer, node, changed);
            writer.rollback();
          }
        }
      }
    }
  }

  private static void assertCursorAfterRemoval(final XmlNodeTrx writer, final long node, final boolean changed) {
    assertTrue(writer.moveTo(node));
    final long right = writer.getRightSiblingKey();
    final long left = writer.getLeftSiblingKey();
    final long parent = writer.getParentKey();
    final boolean merged = writer.getKind() != NodeKind.TEXT && isText(writer, left) && isText(writer, right);
    writer.moveTo(node);
    if (changed) {
      if (writer.getKind() == NodeKind.ELEMENT) {
        writer.setName(RENAMED);
      } else {
        writer.setValue("changed");
      }
    }
    writer.remove();
    final long expected = right != NONE && !merged
        ? right
        : left != NONE
            ? left
            : parent;
    assertEquals(expected, writer.getNodeKey(), "node " + node + (changed
        ? " after a change of it"
        : ""));
  }

  private static boolean isText(final XmlNodeTrx writer, final long key) {
    return key != NONE && writer.moveTo(key) && writer.getKind() == NodeKind.TEXT;
  }

  private static List<Long> structuralNodes(final XmlNodeTrx writer) {
    final List<Long> keys = new ArrayList<>();
    for (long key = 1; key <= writer.getMaxNodeKey(); key++) {
      if (writer.moveTo(key) && writer.getKind() != NodeKind.ATTRIBUTE && writer.getKind() != NodeKind.NAMESPACE) {
        keys.add(key);
      }
    }
    return keys;
  }
}
