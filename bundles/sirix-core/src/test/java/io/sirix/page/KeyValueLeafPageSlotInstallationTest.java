package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.parallel.Isolated;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("MEM-204")
@Isolated
final class KeyValueLeafPageSlotInstallationTest {

  @ParameterizedTest
  @MethodSource("representations")
  void descriptorRetainsCompanionAndInlineReplacementRemovesIt(final NodeKind kind, final boolean nativeInput,
      final boolean deweyIDs, final int replacement) {
    final ResourceConfiguration config =
        new ResourceConfiguration.Builder("slot-installation").useDeweyIDs(deweyIDs).build();
    try (final Arena arena = Arena.ofConfined();
        final KeyValueLeafPage page = new KeyValueLeafPage(1L, IndexType.DOCUMENT, config, 1, null, null, false)) {
      final int slot = 7;
      final long nodeKey = (1L << Constants.NDP_NODE_COUNT_EXPONENT) + slot;
      final int fieldCount = NodeFieldLayout.fieldCountForKind(kind.getId());
      final byte[] data = new byte[2 + fieldCount];
      data[0] = kind.getId();
      data[1 + fieldCount] = kind == NodeKind.OBJECT_NAMED_STRING
          ? ObjectNamedStringNode.PAYLOAD_FLAG_OVERFLOW
          : ObjectNamedNumberNode.PAYLOAD_TYPE_OVERFLOW;
      final MemorySegment input = nativeInput
          ? arena.allocate(data.length)
          : MemorySegment.ofArray(data);
      if (nativeInput) {
        MemorySegment.copy(data, 0, input, ValueLayout.JAVA_BYTE, 0L, data.length);
      }
      final PageReference companion = new PageReference().setKey(4096);
      page.setPageReference(nodeKey, companion);
      page.setSlotWithNodeKind(input, slot, kind.getId());
      assertSame(companion, page.getPageReference(nodeKey));
      assertTrue(page.isFusedOverflowDescriptor(slot));
      assertTrue(page.getSlot(slot).isNative());
      assertArrayEquals(data, page.getSlot(slot).toArray(ValueLayout.JAVA_BYTE));

      try (var fullTarget = new KeyValueLeafPage(1L, IndexType.DOCUMENT, config, 2, null, null, false)) {
        saturateTail(fullTarget);
        fullTarget.copySlotFromPage(page, slot);
        assertSame(companion, fullTarget.getPageReference(nodeKey), "a full target preserves the companion");
        assertTrue(fullTarget.hasSideSlot(slot));
        assertArrayEquals(data, fullTarget.getSideSlotImage(slot).asSlice(0, data.length)
                                        .toArray(ValueLayout.JAVA_BYTE));
      }

      final var retained = new OverflowPage(new byte[32]);
      StoredOverflowPages.GLOBAL.retain(companion, retained, page, nodeKey, 1, 1);
      assertSame(retained, companion.getPage());
      data[1 + fieldCount] = 0;
      if (nativeInput) {
        MemorySegment.copy(data, 0, input, ValueLayout.JAVA_BYTE, 0L, data.length);
      }
      if (replacement == 0) {
        page.setSlotWithNodeKind(input, slot, kind.getId());
      } else if (replacement == 1) {
        page.setSlotDirect(input, 0, data.length, slot);
      } else {
        final long offset = page.prepareHeapForDirectWrite(data.length, 0);
        MemorySegment.copy(input, 0, page.getSlottedPage(), offset, data.length);
        page.completeDirectWrite(kind.getId(), nodeKey, slot, data.length, null);
      }
      assertNull(page.getPageReference(nodeKey));
      assertNull(companion.getPage(), "inline replacement releases the retained overflow payload");
      assertArrayEquals(data, page.getSlot(slot).toArray(ValueLayout.JAVA_BYTE));
    }
  }

  private static void saturateTail(final KeyValueLeafPage page) {
    final int slot = 900;
    final long key = (page.getPageKey() << Constants.NDP_NODE_COUNT_EXPONENT) + slot;
    final int padding = PageConstants.MAX_RECORD_SIZE
        - (page.areDeweyIDsStored() ? PageLayout.DEWEY_ID_TRAILER_SIZE : 0);
    while (true) {
      final long offset = page.prepareHeapForDirectWriteOrOverflow(padding, 0);
      if (offset == KeyValueLeafPage.DIRECT_WRITE_OVERFLOW) {
        break;
      }
      page.getSlottedPage().asSlice(offset, padding).fill((byte) 0);
      page.completeDirectWrite(0, key, slot, padding, null);
    }
    final int remaining = (int) (page.getSlottedPage().byteSize() - PageLayout.HEAP_START
        - PageLayout.getHeapEnd(page.getSlottedPage()));
    final int bytes = remaining - (page.areDeweyIDsStored() ? PageLayout.DEWEY_ID_TRAILER_SIZE : 0);
    if (bytes >= 0 && remaining > 0) {
      final long offset = page.prepareHeapForDirectWriteOrOverflow(bytes, 0);
      page.getSlottedPage().asSlice(offset, bytes).fill((byte) 0);
      page.completeDirectWrite(0, key, slot, bytes, null);
    }
  }

  private static Stream<Arguments> representations() {
    return Stream.of(NodeKind.OBJECT_NAMED_STRING, NodeKind.OBJECT_NAMED_NUMBER)
                 .flatMap(kind -> Stream.of(Arguments.of(kind, false, false, 0), Arguments.of(kind, false, true, 0),
                     Arguments.of(kind, true, false, 0), Arguments.of(kind, true, true, 0),
                     Arguments.of(kind, false, false, 1), Arguments.of(kind, false, true, 1),
                     Arguments.of(kind, true, false, 1), Arguments.of(kind, true, true, 1),
                     Arguments.of(kind, false, false, 2), Arguments.of(kind, false, true, 2),
                     Arguments.of(kind, true, false, 2), Arguments.of(kind, true, true, 2)));
  }
}
