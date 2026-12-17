package io.sirix.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.NullNode;
import io.sirix.node.xml.NamespaceNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * VER-206: the record's revision pair survives materialization and page-field growth. The oracle is
 * the supplied field values, independently of their encoding; a misaddressed update or stale
 * snapshot must fail. FlyweightNode's snapshot contract also requires independent Dewey bytes.
 */
final class LeafRevisionRepresentationTest {
  @ParameterizedTest
  @CsvSource({"boolean,true", "boolean,false", "null,true", "null,false", "namespace,true", "namespace,false"})
  void revisionPairAndOtherFieldsSurvivePageGrowth(final String kind, final boolean useDeweyIds) {
    final var hash = LongHashFunction.xx3();
    final byte[] dewey = useDeweyIds
        ? SirixDeweyID.newRootID().toBytes()
        : null;
    final FlyweightNode record = switch (kind) {
      case "boolean" -> new BooleanNode(1000, 999, -1, 1, 1001, 998, 0, true, hash, dewey);
      case "null" -> new NullNode(1000, 999, -1, 1, 1001, 998, 0, hash, dewey);
      case "namespace" -> new NamespaceNode(1000, 999, -1, 1, 5, 6, 7, 8, 0, hash, dewey, new QNm("urn:test", "p", ""));
      default -> throw new AssertionError(kind);
    };
    final Node node = (Node) record;
    final var detached = record.toSnapshot();
    // A materialized copy has the same record identity; a distinct key cannot alias that identity.
    assertEquals(record, detached);
    assertFalse(record.toString().isBlank(), "Object.toString must provide a textual representation");
    assertEquals(record.hashCode(), detached.hashCode());
    final Node other = (Node) record.toSnapshot();
    other.setNodeKey(1001);
    assertNotEquals(node, other);
    assertFalse(node.equals(new Object()));
    assertFalse(node.equals(null));
    assertEquals(-1, detached.getPreviousRevisionNumber());
    assertEquals(1, detached.getLastModifiedRevisionNumber());
    assertArrayEquals(dewey, detached.getDeweyIDAsBytes());
    final var config =
        ResourceConfiguration.newBuilder("res").hashKind(HashType.ROLLING).useDeweyIDs(useDeweyIds).build();
    try (final var arena = Arena.ofConfined();
        final var page = new KeyValueLeafPage(0, IndexType.DOCUMENT, config, 1, arena.allocate(SIXTYFOUR_KB), null)) {
      record.setWriteSingleton(true);
      page.serializeNewRecord(record, 1000, 0);
      final var segment = page.getSlottedPage();
      record.bind(segment, PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(segment, 0)), 1000, 0);
      record.setOwnerPage(page);
      // VER-206 work budget: 10..13 all fit one signed LEB128 byte. Equal-width updates
      // must not append another record even when a fallback would preserve the values.
      node.setPreviousRevision(10);
      node.setLastModifiedRevision(11);
      final int heapEnd = PageLayout.getHeapEnd(page.getSlottedPage());
      node.setPreviousRevision(12);
      node.setLastModifiedRevision(13);
      assertEquals(12, node.getPreviousRevisionNumber());
      assertEquals(13, node.getLastModifiedRevisionNumber());
      assertEquals(heapEnd, PageLayout.getHeapEnd(page.getSlottedPage()),
          "equal-width revision updates consume zero additional page-heap bytes");
      for (final int revision : new int[] {2, 8192, 3, 1048576}) {
        node.setPreviousRevision(revision - 1);
        node.setLastModifiedRevision(revision);
        node.setParentKey(1000000);
        if (node instanceof NamespaceNode namespace) {
          namespace.setPathNodeKey(1000001);
          namespace.setPrefixKey(1000002);
          namespace.setLocalNameKey(1000003);
          namespace.setURIKey(1000004);
          namespace.setHash(123456789);
        } else if (node instanceof NullNode value) {
          value.setLeftSiblingKey(1000005);
          value.setRightSiblingKey(1000006);
        } else if (node instanceof BooleanNode value) {
          value.setValue(false);
        }
        final var snapshot = (Node) record.toSnapshot();
        assertEquals(revision - 1, snapshot.getPreviousRevisionNumber());
        assertEquals(revision, snapshot.getLastModifiedRevisionNumber());
        assertEquals(1000000, snapshot.getParentKey());
        assertArrayEquals(dewey, snapshot.getDeweyIDAsBytes());
        if (snapshot instanceof NamespaceNode namespace) {
          assertEquals(1000001, namespace.getPathNodeKey());
          assertEquals(1000002, namespace.getPrefixKey());
          assertEquals(1000003, namespace.getLocalNameKey());
          assertEquals(1000004, namespace.getURIKey());
          assertEquals(123456789, namespace.getHash());
        } else if (snapshot instanceof NullNode value) {
          assertEquals(1000005, value.getLeftSiblingKey());
          assertEquals(1000006, value.getRightSiblingKey());
        } else if (snapshot instanceof BooleanNode value) {
          assertEquals(false, value.getValue());
        }
      }
      assertEquals(-1, detached.getPreviousRevisionNumber());
      assertEquals(1, detached.getLastModifiedRevisionNumber());
      record.unbind();
      assertEquals(1048575, node.getPreviousRevisionNumber());
      assertEquals(1048576, node.getLastModifiedRevisionNumber());
    }
  }
}
