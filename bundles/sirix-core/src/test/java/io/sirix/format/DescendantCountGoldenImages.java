package io.sirix.format;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.counts.CountModel;
import io.sirix.index.path.summary.PathNode;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.page.KeyValueLeafPage;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;

import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.FIELD;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.carriesCount;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

final class DescendantCountGoldenImages {
  private static final HexFormat HEX = HexFormat.of();
  private static final List<NodeKind> JSON = List.of(NodeKind.JSON_DOCUMENT, NodeKind.OBJECT, NodeKind.ARRAY,
      NodeKind.OBJECT_NAMED_OBJECT, NodeKind.OBJECT_NAMED_ARRAY, NodeKind.BOOLEAN_VALUE, NodeKind.NUMBER_VALUE,
      NodeKind.STRING_VALUE, NodeKind.NULL_VALUE, NodeKind.OBJECT_NAMED_BOOLEAN, NodeKind.OBJECT_NAMED_NUMBER,
      NodeKind.OBJECT_NAMED_STRING, NodeKind.OBJECT_NAMED_NULL, NodeKind.PATH);
  private static final List<NodeKind> XML = List.of(NodeKind.XML_DOCUMENT, NodeKind.ELEMENT, NodeKind.TEXT,
      NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.PROCESSING_INSTRUCTION, NodeKind.COMMENT, NodeKind.PATH);

  private DescendantCountGoldenImages() {}

  private static String field(final NodeKind kind, final CountModel.Settings settings, final long count) {
    return carriesCount(kind) && settings.counts
        ? FIELD.get(count)
        : "";
  }

  private static String codec(final NodeKind kind, final CountModel.Settings settings, final long count) {
    final String field = field(kind, settings, count);
    final String hash = settings.hashKind == HashType.ROLLING
        ? "0000000000000000"
        : "";
    return switch (kind) {
      case OBJECT -> "180200000000000000" + hash + field;
      case ARRAY -> "19020000000002000000" + hash + field;
      case OBJECT_NAMED_OBJECT -> "34020000000000020000" + hash + "00" + field;
      case OBJECT_NAMED_ARRAY -> "35020000000000020000" + hash + "00" + field;
      case ELEMENT -> "01020000000002000000000000" + hash + field + "0000";
      case JSON_DOCUMENT -> "1f00" + field + "0204";
      case XML_DOCUMENT -> "0900" + hash + field + "0204";
      case PATH -> "10010000000000000000ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
          + "0000000000000000" + field + "00000000000000000000000000010100000001000000";
      case STRING_VALUE -> "1e0200000000000278";
      case BOOLEAN_VALUE -> "1b020000000001";
      case NUMBER_VALUE -> "1c02000000000200";
      case NULL_VALUE -> "1d0200000000";
      case OBJECT_NAMED_BOOLEAN -> "300200000002000001";
      case OBJECT_NAMED_NUMBER -> "31020000000200000200";
      case OBJECT_NAMED_STRING -> "3202000000020000000278";
      case OBJECT_NAMED_NULL -> "3302000000020000";
      case TEXT -> "030200000000000278";
      case COMMENT -> "080200000000000278";
      case ATTRIBUTE -> "0202020000000000000278";
      case NAMESPACE -> "0d02020000000000";
      case PROCESSING_INSTRUCTION -> "07020000000002000000000000000278";
      default -> throw new IllegalArgumentException(kind.toString());
    };
  }

  private static String heap(final NodeKind kind, final CountModel.Settings settings, final long count) {
    final String field = field(kind, settings, count);
    final int width = field.length() / 2;
    return switch (kind) {
      case OBJECT -> "1800010203040506070f1002000000000000000000000000000000" + field;
      case ARRAY -> "1900010203040506070810110200000000020000000000000000000000" + field;
      case OBJECT_NAMED_OBJECT -> "34000102030405060708091112020000000000020000000000000000000000" + field;
      case OBJECT_NAMED_ARRAY -> "35000102030405060708091112020000000000020000000000000000000000" + field;
      case ELEMENT -> elementHeader(width) + "0200000000020000000000000000000000000000" + field + "0000";
      case JSON_DOCUMENT -> "1f" + rootHeader(width) + "000000" + field + "02040000000000000000";
      case XML_DOCUMENT -> "09" + rootHeader(width) + "000000" + field + "02040000000000000000";
      case PATH -> codec(kind, settings, count);
      case STRING_VALUE -> "1e0001020304050200000000000278";
      case BOOLEAN_VALUE -> "1b000102030405020000000001";
      // The 02 before the last byte is the tag FMT-219 freezes for an Integer. This image was first
      // written against the earlier slotted-heap tag table, which tagged an Integer 0, and changed
      // with FMT-219.
      case NUMBER_VALUE -> "1c00010203040502000000000200";
      case NULL_VALUE -> "1d00010203040200000000";
      case OBJECT_NAMED_BOOLEAN -> "3000010203040506070200000002000001";
      case OBJECT_NAMED_NUMBER -> "310001020304050607020000000200000200";
      case OBJECT_NAMED_STRING -> "32000102030405060702000000020000000278";
      case OBJECT_NAMED_NULL -> "330001020304050602000000020000";
      case TEXT -> "030001020304050200000000000278";
      case COMMENT -> "080001020304050200000000000278";
      case ATTRIBUTE -> "02000102030405060702020000000000000278";
      case NAMESPACE -> "0d0001020304050607020200000000000000000000000000";
      case PROCESSING_INSTRUCTION -> "07000102030405060708090a0b0c0c020000000002000000000000000278";
      default -> throw new IllegalArgumentException(kind.toString());
    };
  }

  private static String elementHeader(final int width) {
    return switch (width) {
      case 0 -> "01000102030405060708090a0b131414";
      case 1 -> "01000102030405060708090a0b131415";
      case 2 -> "01000102030405060708090a0b131416";
      case 3 -> "01000102030405060708090a0b131417";
      case 9 -> "01000102030405060708090a0b13141d";
      default -> throw new IllegalArgumentException(Integer.toString(width));
    };
  }

  private static String rootHeader(final int width) {
    return switch (width) {
      case 0 -> "00010203030405";
      case 1 -> "00010203040506";
      case 2 -> "00010203050607";
      case 3 -> "00010203060708";
      case 9 -> "000102030c0d0e";
      default -> throw new IllegalArgumentException(Integer.toString(width));
    };
  }

  static void assertImages(final CountModel model, final CountModel.Settings settings, final Path directory,
      final boolean slotted) throws Exception {
    final Path database = model.create(Files.createTempDirectory(directory, "images-"), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final ResourceConfiguration configuration = session.getResourceConfig();
      for (final NodeKind kind : model == CountModel.JSON
          ? JSON
          : XML) {
        for (final long count : carriesCount(kind)
            ? FIELD.keySet()
            : List.of(0L)) {
          final long key = kind == NodeKind.JSON_DOCUMENT || kind == NodeKind.XML_DOCUMENT
              ? 0
              : 1;
          final byte[] expected = HEX.parseHex(codec(kind, settings, count));
          final BytesIn<?> input = Bytes.wrapForRead(expected);
          final DataRecord record = configuration.recordPersister.deserialize(input, key, null, configuration);
          assertEquals(0, input.remaining(), kind + ": complete codec image consumed");
          assertRecord(record, kind, key, settings.counts && carriesCount(kind)
              ? count
              : 0);
          if (slotted) {
            try (final KeyValueLeafPage page = DescendantCountSlottedRecordConformanceTest.page(configuration)) {
              DescendantCountSlottedRecordConformanceTest.install(page, record, configuration);
              final int slot = StorageEngineReader.recordPageOffset(key);
              assertArrayEquals(HEX.parseHex(heap(kind, settings, count)), page.getSlotAsByteArray(slot),
                  kind + " " + settings + " " + count + ": complete slotted image");
              assertEquals(kind == NodeKind.PATH
                  ? 0
                  : kind.getId(), page.getSlotNodeKindId(slot));
              final DataRecord decoded = writer.getStorageEngineWriter().getValue(page, key);
              assertNotNull(decoded);
              assertRecord(decoded, kind, key, settings.counts && carriesCount(kind)
                  ? count
                  : 0);
            }
          } else {
            final BytesOut<?> output = Bytes.elasticHeapByteBuffer();
            configuration.recordPersister.serialize(output, record, configuration);
            assertArrayEquals(expected, output.toByteArray(), kind + " " + settings + " " + count);
          }
        }
      }
      writer.rollback();
    }
  }

  private static void assertRecord(final DataRecord record, final NodeKind kind, final long key, final long count) {
    assertEquals(kind, record.getKind());
    assertEquals(key, record.getNodeKey());
    final Node node = (Node) record;
    assertEquals(key == 0
        ? -1
        : 0, node.getParentKey());
    assertEquals(key == 0
        ? 1
        : 0, node.getPreviousRevisionNumber());
    assertEquals(key == 0
        ? 2
        : 0, node.getLastModifiedRevisionNumber());
    if (record instanceof StructNode structure) {
      assertEquals(-1, structure.getRightSiblingKey());
      assertEquals(-1, structure.getLeftSiblingKey());
      assertEquals(0, structure.getChildCount());
      assertEquals(count, structure.getDescendantCount());
      assertEquals(-1, structure.getFirstChildKey());
      assertEquals(-1, structure.getLastChildKey());
      if (carriesCount(kind) && kind != NodeKind.PATH)
        assertEquals(0, structure.getHash());
    }
    if (record instanceof NameNode name) {
      assertEquals(0, name.getLocalNameKey());
      assertEquals(0, name.getPathNodeKey());
      if (kind == NodeKind.ELEMENT || kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE
          || kind == NodeKind.PROCESSING_INSTRUCTION || kind == NodeKind.PATH) {
        assertEquals(0, name.getPrefixKey());
        assertEquals(0, name.getURIKey());
      }
    }
    if (record instanceof ElementNode element) {
      assertEquals(0, element.getAttributeCount());
      assertEquals(0, element.getNamespaceCount());
    }
    if (record instanceof ArrayNode array)
      assertEquals(0, array.getPathNodeKey());
    if (record instanceof ValueNode value)
      assertEquals("x", value.getValue());
    if (record instanceof BooleanNode value)
      assertEquals(true, value.getValue());
    if (record instanceof ObjectNamedBooleanNode value)
      assertEquals(true, value.getValue());
    if (record instanceof NumberNode value)
      assertEquals(0, value.getValue().intValue());
    if (record instanceof ObjectNamedNumberNode value)
      assertEquals(0, value.getValue().intValue());
    if (record instanceof PathNode path) {
      assertEquals(NodeKind.ELEMENT, path.getPathKind());
      assertEquals(1, path.getReferences());
      assertEquals(1, path.getLevel());
      assertEquals(0, path.getPathNodeKey());
    }
  }
}
