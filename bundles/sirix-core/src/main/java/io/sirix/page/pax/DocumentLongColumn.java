package io.sirix.page.pax;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.page.OlderFragmentChecksums;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.settings.Constants;
import java.util.Arrays;
import java.util.Objects;

/**
 * Reusable, detached integer column for a single document fragment. An ordinal is a slot rank only
 * when every occupied slot contributed one number and the encoder preserved their order in one tag.
 * This view does not resolve older fragments or establish which revision owns a slot.
 */
public final class DocumentLongColumn {
  private final NumberRegion.Header header = new NumberRegion.Header();
  private final long[] bitmap = new long[Constants.NDP_NODE_COUNT / Long.SIZE];
  private final long[] values = new long[Constants.NDP_NODE_COUNT];
  private final int[] slots = new int[Constants.NDP_NODE_COUNT];
  private int size;

  /**
   * Read the newest physical fragment at a retained revision through an existing read-only pin. Only
   * slots returned by this method are resolved. Callers must use ordinary reconstruction for an
   * absent slot or a false result. This class is thread-confined.
   */
  public boolean read(final StorageEngineReader pin, final int revision, final long pageKey) {
    return read(pin, revision, pageKey, -1, -1);
  }

  /** Also allow a mixed fragment when the selected name covers exactly the integer tag. */
  boolean read(final StorageEngineReader pin, final int revision, final long pageKey, final int nameKey,
      final long pathKey) {
    size = 0;
    if (pin instanceof StorageEngineWriter || revision < 0 || revision > pin.getRevisionNumber() || pageKey < 0) {
      throw new IllegalArgumentException("Expected a committed document page within the reader's snapshot");
    }
    final var root = pin.loadRevRoot(revision);
    final var ref = pin.getReferenceToLeafOfSubtree(root.getIndirectDocumentIndexPageReference(), pageKey, -1,
        IndexType.DOCUMENT, root);
    if (ref == null || ref.getKey() < 0 || !ref.hasHash()) {
      return false;
    }
    final int mask = RegionTable.maskOf(RegionTable.KIND_NUMBER) | (nameKey < 0
        ? 0
        : RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY));
    try (var page = pin.getReader().readRegionsOnly(ref, pin.getResourceSession().getResourceConfig(), mask, 0)) {
      if (page != null) {
        OlderFragmentChecksums.requireOfHead(ref, page.olderFragmentChecksumCount());
      }
      return page != null && page.getPageKey() == pageKey && page.getRevision() <= revision
          && decode(page, nameKey, pathKey);
    }
  }

  /** Decode into caller-owned scratch. A rejected fragment leaves this view empty. */
  boolean decode(final RegionsOnlyPage page) {
    return decode(page, -1, -1);
  }

  private boolean decode(final RegionsOnlyPage page, final int nameKey, final long pathKey) {
    size = 0;
    if (!page.hasCompleteColumnCoverage() || !page.hasSlotBitmap() || page.numberHeaderInto(header) == null
        || !aligned(header, page.getPopulatedSlotCount())) {
      return false;
    }
    if (header.count == page.getPopulatedSlotCount()) {
      if (extractSlots(page) != header.count) {
        return false;
      }
    } else if (!matchesField(page, nameKey, pathKey)) {
      return false;
    }
    NumberRegion.decodeAllValues(Objects.requireNonNull(page.regionPayload(RegionTable.KIND_NUMBER)), header, values);
    size = header.count;
    return true;
  }

  private boolean matchesField(final RegionsOnlyPage page, final int nameKey, final long pathKey) {
    if (nameKey < 0 || page.nameKeyPayload() == null || page.definedSlotCount() != page.getPopulatedSlotCount()) {
      return false;
    }
    // A name can span several paths. Reject any non-bijective group, including mixed value types.
    final long tag = header.tagKind == NumberRegion.TAG_KIND_PATH_NODE
        ? pathKey
        : nameKey;
    if (header.dict[0] != tag
        || ObjectKeyNameKeyRegion.findMatchingSlots(page.nameKeyPayload(), nameKey, slots) != header.count) {
      return false;
    }
    for (int i = 0; i < header.count; i++) {
      if (!page.definesSlot(slots[i])) {
        return false;
      }
    }
    return true;
  }

  private int extractSlots(final RegionsOnlyPage page) {
    Arrays.fill(bitmap, 0L);
    page.orDefinedSlotsInto(bitmap);
    int ordinal = 0;
    for (int word = 0; word < bitmap.length; word++) {
      for (long bits = bitmap[word]; bits != 0; bits &= bits - 1) {
        slots[ordinal++] = word * Long.SIZE + Long.numberOfTrailingZeros(bits);
      }
    }
    return ordinal;
  }

  static boolean aligned(final NumberRegion.Header h, final int populated) {
    return h.count > 0 && h.count <= Constants.NDP_NODE_COUNT && h.count <= populated && h.dictSize == 1
        && h.tagStart[0] == 0 && h.tagCount[0] == h.count
        && (!NumberRegion.isDelta(h.encodingKind) || h.deltaHeader != null && h.deltaHeader.count == h.count);
  }

  public int size() {
    return size;
  }

  public int slot(final int ordinal) {
    return slots[Objects.checkIndex(ordinal, size)];
  }

  public long value(final int ordinal) {
    return values[Objects.checkIndex(ordinal, size)];
  }
}
