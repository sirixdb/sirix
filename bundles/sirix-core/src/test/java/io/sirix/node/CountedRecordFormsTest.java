/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.JsonDocumentRootNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.XmlDocumentRootNode;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-501 for the two forms a counted record is written in outside a page of its own resource.
 *
 * <p>
 * A record object can be asked for its page image without a resource setting. That form is the one
 * of a resource that stores descendant counts, the default: the same bytes and the same length as
 * the form that is told so, and exactly the count field longer than the form of a resource without
 * counts. The count 300 is two LEB128 bytes.
 *
 * <p>
 * A document root is also read from the stream image a record is exchanged in. That image holds the
 * count exactly when the resource stores counts, and a reader has to consume exactly the record:
 * the test writes two roots one after the other and reads both through one reused object, so a
 * reader that takes a field too many or too few is caught by the second record.
 */
final class CountedRecordFormsTest {

  private static final LongHashFunction HASH_FUNCTION = LongHashFunction.xx3();
  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  private static final long COUNT = 300L;
  private static final int COUNT_BYTES = 2;

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = NodeKind.class,
      names = {"ARRAY", "OBJECT", "OBJECT_NAMED_OBJECT", "OBJECT_NAMED_ARRAY", "ELEMENT", "JSON_DOCUMENT",
          "XML_DOCUMENT"})
  @DisplayName("FMT-501: a counted record asked for its image without a setting writes the image of a resource with counts")
  void theFormWithoutASettingStoresTheCount(final NodeKind kind) {
    final FlyweightNode record = (FlyweightNode) container(kind);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment plain = arena.allocate(256);
      final MemorySegment counted = arena.allocate(256);
      final MemorySegment uncounted = arena.allocate(256);
      final long offset = 5L;

      final int plainLength = record.serializeToHeap(plain, offset);
      final int countedLength = record.serializeToHeap(counted, offset, true);
      final int uncountedLength = record.serializeToHeap(uncounted, offset, false);

      assertEquals(countedLength, plainLength, "bytes written without a setting");
      assertArrayEquals(counted.asSlice(offset, countedLength).toArray(ValueLayout.JAVA_BYTE),
          plain.asSlice(offset, plainLength).toArray(ValueLayout.JAVA_BYTE), "the image written without a setting");
      assertEquals(uncountedLength + COUNT_BYTES, plainLength, "the count field is the only difference in length");
    }
  }

  @ParameterizedTest(name = "{0} counts={1} hashes={2}")
  @CsvSource({"JSON_DOCUMENT,true,NONE", "JSON_DOCUMENT,true,ROLLING", "JSON_DOCUMENT,false,NONE",
      "XML_DOCUMENT,true,NONE", "XML_DOCUMENT,true,ROLLING", "XML_DOCUMENT,false,NONE"})
  @DisplayName("FMT-501: a document root read from its stream image holds the count exactly when the resource stores counts")
  void aDocumentRootIsReadFromItsStreamImage(final NodeKind kind, final boolean counts, final HashType hashKind) {
    final ResourceConfiguration config =
        new ResourceConfiguration.Builder("root").hashKind(hashKind).descendantCounts(counts).build();
    final StructNode first = root(kind, 1L, COUNT);
    final StructNode second = root(kind, NULL_KEY, 0L);
    first.setHash(0x1122334455667788L);
    second.setHash(0x0102030405060708L);

    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    kind.serialize(sink, first, config);
    final long end = sink.writePosition();
    kind.serialize(sink, second, config);
    final long total = sink.writePosition();

    final StructNode reused = root(kind, 77L, 77L);
    final BytesIn<?> source = sink.asBytesIn();
    readInto(reused, source, config);
    assertEquals(end, source.position(), "the reader consumed exactly the first record");
    assertEquals(0L, reused.getNodeKey(), "nodeKey");
    assertEquals(1L, reused.getFirstChildKey(), "firstChildKey");
    assertEquals(1L, reused.getChildCount(), "childCount of a root with a child");
    assertEquals(counts
        ? COUNT
        : 0L, reused.getDescendantCount(), "descendantCount");
    if (kind == NodeKind.XML_DOCUMENT) {
      assertEquals(hashKind == HashType.ROLLING
          ? 0x1122334455667788L
          : 0L, reused.getHash(), "hash");
    }

    readInto(reused, source, config);
    assertEquals(total, source.position(), "the reader consumed exactly the second record");
    assertEquals(NULL_KEY, reused.getFirstChildKey(), "firstChildKey of the empty root");
    assertEquals(0L, reused.getChildCount(), "childCount of the empty root");
    assertEquals(0L, reused.getDescendantCount(), "descendantCount of the empty root");
    if (kind == NodeKind.XML_DOCUMENT) {
      assertEquals(hashKind == HashType.ROLLING
          ? 0x0102030405060708L
          : 0L, reused.getHash(), "hash of the empty root");
    }
  }

  private static StructNode root(final NodeKind kind, final long firstChildKey, final long descendantCount) {
    final long childCount = firstChildKey == NULL_KEY
        ? 0L
        : 1L;
    return kind == NodeKind.JSON_DOCUMENT
        ? new JsonDocumentRootNode(0L, firstChildKey, firstChildKey, childCount, descendantCount, HASH_FUNCTION)
        : new XmlDocumentRootNode(0L, firstChildKey, firstChildKey, childCount, descendantCount, HASH_FUNCTION);
  }

  private static void readInto(final StructNode reused, final BytesIn<?> source, final ResourceConfiguration config) {
    if (reused instanceof JsonDocumentRootNode json) {
      json.readFrom(source, 0L, null, HASH_FUNCTION, config);
    } else {
      ((XmlDocumentRootNode) reused).readFrom(source, 0L, null, HASH_FUNCTION, config);
    }
  }

  private static StructNode container(final NodeKind kind) {
    final long key = 100L;
    return switch (kind) {
      case ARRAY ->
        new ArrayNode(key, 90L, 7L, 3, 5, 101L, 99L, 102L, 110L, 70L, COUNT, 0L, HASH_FUNCTION, (byte[]) null);
      case OBJECT ->
        new ObjectNode(key, 90L, 3, 5, 101L, 99L, 102L, 110L, 70L, COUNT, 0L, HASH_FUNCTION, (byte[]) null);
      case OBJECT_NAMED_OBJECT -> new ObjectNamedObjectNode(key, 90L, 101L, 99L, 102L, 110L, 17, 7L, 3, 5, 0L, 70L,
          COUNT, HASH_FUNCTION, (byte[]) null);
      case OBJECT_NAMED_ARRAY -> new ObjectNamedArrayNode(key, 90L, 101L, 99L, 102L, 110L, 17, 7L, 3, 5, 0L, 70L, COUNT,
          HASH_FUNCTION, (byte[]) null);
      case ELEMENT ->
        new ElementNode(key, 90L, 3, 5, 101L, 99L, 102L, 110L, 70L, COUNT, 0L, 7L, 11, 17, 13, HASH_FUNCTION,
            (byte[]) null, new LongArrayList(new long[] {103L}), new LongArrayList(new long[] {105L}), new QNm("e"));
      case JSON_DOCUMENT, XML_DOCUMENT -> root(kind, 1L, COUNT);
      default -> throw new AssertionError(kind);
    };
  }
}
