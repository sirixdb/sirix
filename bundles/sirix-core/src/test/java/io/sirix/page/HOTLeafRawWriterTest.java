package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.settings.VersioningType;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pins the smallest leaf: one key, which is the common prefix, and one value of one byte. */
final class HOTLeafRawWriterTest {
  @Test
  void theOnlyKeyOfALeafIsItsPrefix() {
    Allocators.getInstance().init(1L << 30);
    final ResourceConfiguration config =
        new ResourceConfiguration.Builder("raw-leaf").versioningApproach(VersioningType.FULL).build();
    try (HOTLeafPage page = new HOTLeafPage(1, 1, IndexType.PROJECTION);
        MemorySegmentBytesOut sink = new MemorySegmentBytesOut()) {
      assertTrue(page.put(new byte[] {1, 2, 3, 4, 5, 6, 7, 8}, new byte[] {42}));
      PageKind.HOT_LEAF_PAGE.serializePage(config, sink, page, SerializationType.DATA);
      final byte[] expected =
          HexFormat.of().parseHex("0c000001010000000a08000102030405060708010000000100000100" + "01002a");
      assertArrayEquals(expected, sink.toByteArray());
    }
  }
}
