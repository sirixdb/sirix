package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.hot.page.HOTLeafBody;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.MemorySegmentBytesOut;

/**
 * Writes kind-12 frames under an explicit packing writer policy (FMT-217). The production
 * serializer emits mode zero for every leaf, so tests of the packed readers build their frames
 * here.
 */
public final class HOTLeafPackingPolicy {
  /** Every body-mode bit FMT-210 assigns. */
  public static final int ALL_MODES = HOTLeafBody.KEY_U8 | HOTLeafBody.VALUE_U8 | HOTLeafBody.POSTING_FRAMES;

  private HOTLeafPackingPolicy() {}

  /** The complete page image, kind byte first, as {@link PagePersister} writes it. */
  public static byte[] serialize(final ResourceConfiguration config, final HOTLeafPage leaf, final int enabledModes) {
    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(128 * 1024)) {
      PageKind.serializeHOTLeaf(config, sink, leaf, enabledModes);
      return sink.toByteArray();
    }
  }
}
