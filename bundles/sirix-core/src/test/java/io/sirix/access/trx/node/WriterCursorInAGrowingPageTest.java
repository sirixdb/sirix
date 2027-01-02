package io.sirix.access.trx.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.StructNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** TXN-924, clause 1: a page that grows leaves the cursor of the writer on its record. */
@Verifies("TXN-924")
final class WriterCursorInAGrowingPageTest {

  /**
   * Each change writes a record of more than 20 bytes anew, so that a page of 64 KiB grows to 128
   * KiB.
   */
  private static final int CHANGES = 4_000;

  /** The first child of the root of both documents, which has no children. */
  private static final long CHANGED = 2;

  @TempDir
  Path directory;

  /** What is read from a block after the page left it must not look right by chance. */
  @BeforeEach
  void overwriteReleasedMemory() {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
  }

  @AfterEach
  void leaveReleasedMemoryAlone() {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
  }

  /** The record of an element with 600 attributes is too long for a slot. */
  @ParameterizedTest
  @ValueSource(ints = {2, 600})
  @DisplayName("TXN-924: the cursor on any node of an XML document reads the same after the page has grown")
  void everyKindOfXmlNode(final int attributes) {
    final String document = "<r><w/><e xmlns:p='urn:p'>text<!--comment--><?target data?></e></r>";
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      final Set<NodeKind> kinds = EnumSet.noneOf(NodeKind.class);
      boolean exists = true;
      for (long node = 1; exists; node += node > 8 && node < attributes
          ? 100
          : 1) {
        database.createResource(ResourceConfiguration.newBuilder("r" + node).build());
        try (XmlResourceSession session = database.beginResourceSession("r" + node);
            InternalXmlNodeTrx writer = (InternalXmlNodeTrx) session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
          writer.moveTo(CHANGED);
          writer.moveToRightSibling();
          for (int i = 0; i < attributes; i++) {
            writer.insertAttribute(new QNm("a" + i), "v" + i, Movement.TOPARENT);
          }
          exists = writer.moveTo(node);
          if (exists && node != CHANGED) {
            kinds.add(writer.getKind());
            final String before = describe(writer);
            change(writer.getStorageEngineWriter());
            assertEquals(before, describe(writer));
          }
          writer.rollback();
        }
      }
      assertEquals(EnumSet.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.TEXT, NodeKind.COMMENT,
          NodeKind.PROCESSING_INSTRUCTION), kinds);
    }
  }

  @Test
  @DisplayName("TXN-924: the cursor on any node of a JSON document reads the same after the page has grown")
  void everyKindOfJsonNode() {
    final String document =
        "[[],{\"s\":\"text\",\"n\":12.5,\"b\":true,\"z\":null,\"o\":{\"k\":1},\"a\":[1]}," + "\"text\",7,false,null]";
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      final Set<NodeKind> kinds = EnumSet.noneOf(NodeKind.class);
      boolean exists = true;
      for (long node = 1; exists; node++) {
        database.createResource(ResourceConfiguration.newBuilder("r" + node).build());
        try (JsonResourceSession session = database.beginResourceSession("r" + node);
            InternalJsonNodeTrx writer = (InternalJsonNodeTrx) session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
          exists = writer.moveTo(node);
          if (exists && node != CHANGED) {
            kinds.add(writer.getKind());
            final String before = describe(writer);
            change(writer.getStorageEngineWriter());
            assertEquals(before, describe(writer));
          }
          writer.rollback();
        }
      }
      assertEquals(12, kinds.size(), kinds.toString());
    }
  }

  /** A record of 512 bytes is the longest that lies in a slot; its value has some bytes less. */
  @Test
  @DisplayName("TXN-924: the cursor on a stored value at the limit of a slot reads the same after the page has grown")
  void valuesAtTheLimitOfASlot() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      for (int length = 470; length <= 515; length++) {
        final String value = "v".repeat(length);
        final String name = "r" + length;
        database.createResource(ResourceConfiguration.newBuilder(name).versioningApproach(VersioningType.FULL).build());
        try (JsonResourceSession session = database.beginResourceSession(name);
            InternalJsonNodeTrx writer = (InternalJsonNodeTrx) session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader("[[],\"" + value + "\",{\"s\":\"" + value + "\"}]"));
          for (final long node : new long[] {3, 5}) {
            writer.getStorageEngineWriter()
                  .<StructNode>prepareRecordForModification(CHANGED, IndexType.DOCUMENT, -1)
                  .setFirstChildKey(3);
            assertTrue(writer.moveTo(node));
            assertEquals(value, writer.getValue());
            assertTrue(writer.moveTo(node));
            change(writer.getStorageEngineWriter());
            assertEquals(value, writer.getValue());
            writer.rollback();
          }
        }
      }
    }
  }

  /** Changes another record of the page, back and forth, without a move of the cursor. */
  private static void change(final StorageEngineWriter storage) {
    for (int i = 0; i < CHANGES; i++) {
      final StructNode node = storage.prepareRecordForModification(CHANGED, IndexType.DOCUMENT, -1);
      node.setFirstChildKey((i & 1) == 0
          ? 1L << 50
          : 3L);
    }
  }

  private static String describe(final XmlNodeTrx node) {
    return node.getNodeKey() + " " + node.getKind() + ' ' + node.getName() + ' ' + node.getValue() + ' '
        + node.getParentKey() + ' ' + node.getFirstChildKey() + ' ' + node.getRightSiblingKey() + ' '
        + node.getAttributeCount() + ' ' + node.getNamespaceCount() + ' ' + node.getPathNodeKey();
  }

  private static String describe(final JsonNodeTrx node) {
    return node.getNodeKey() + " " + node.getKind() + ' ' + node.getName() + ' ' + node.getValue() + ' '
        + node.getParentKey() + ' ' + node.getFirstChildKey() + ' ' + node.getRightSiblingKey() + ' '
        + node.getPathNodeKey();
  }
}
