package io.sirix.page;

import io.sirix.api.StorageEngineReader;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.row.LabelsBesideRows;
import io.sirix.page.row.RowFrames;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowPageOpener;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowSlots;
import io.sirix.page.row.ScratchBytes;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.ValueClass;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * What a {@link KeyValueLeafPage} has that was stored as rows (FMT-272): the body as it was read, until
 * it is opened with the shapes of its revision; then a {@link RowPage}, and beside it the slots that
 * came from fragments in the slotted form. The page that has it owns it.
 */
final class RowLeaf {

  private static final int WORDS = PageLayout.BITMAP_WORDS;
  private static final LongAdder EXPANDED = new LongAdder();
  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<long[]> SLOTS_OF_NAME = ThreadLocal.withInitial(() -> new long[WORDS]);

  private final int bodyBytes;
  private @Nullable MemorySegment image;
  private @Nullable RowPage rows;
  private final @Nullable KeyValueLeafPage rest;
  /** The labels of the records that only an overflow page has; {@code null} if there are none. */
  private @Nullable LabelsBesideRows labels;

  /**
   * A page as it was read.
   *
   * @param image has the body from its first byte on
   */
  RowLeaf(final MemorySegment image, final int bodyBytes) {
    this.image = image;
    this.bodyBytes = bodyBytes;
    this.rest = null;
  }

  private RowLeaf(final RowPage rows, final @Nullable KeyValueLeafPage rest, final @Nullable LabelsBesideRows labels) {
    this.bodyBytes = 0;
    this.rows = rows;
    this.rest = rest;
    this.labels = labels;
  }

  /** How many pages of rows this process gave the slotted form, for tests of who needs it. */
  static long expandedPages() {
    return EXPANDED.sum();
  }

  boolean isOpen() {
    return rows != null;
  }

  /** The rows, {@code null} as long as the page is not opened. */
  @Nullable RowPage openRows() {
    return rows;
  }

  RowPage rows(final long pageKey) {
    final RowPage open = rows;
    if (open == null) {
      throw new IllegalStateException(
          "Row page " + pageKey + " was read without the shape table of its revision and cannot be used");
    }
    return open;
  }

  /** The slots from fragments in the slotted form. None of them is only a label: those are {@link #labels}. */
  @Nullable KeyValueLeafPage rest() {
    return rest;
  }

  /** The labels of the records that only an overflow page has; {@code null} if there are none. */
  @Nullable LabelsBesideRows labels() {
    return labels;
  }

  /**
   * Check the page and make it readable.
   *
   * @param forScan whether one scan reads it through its lanes and nobody asks for a slot
   */
  void open(final long pageKey, final ShapeTable shapes, final Map<Long, PageReference> references,
      final boolean forScan) {
    final MemorySegment body = image;
    if (body == null) {
      return;
    }
    final RowPageOpener opener = RowPageOpener.current();
    final RowPage opened = forScan && references.isEmpty()
        ? opener.openForScan(body, bodyBytes, pageKey, shapes)
        : opener.open(body, bodyBytes, pageKey, shapes);
    image = null;
    rows = opened;
    labels = opener.labelsBeside();
    // Each reference is that of an overflow value or of a slot without a row, and no value lacks one.
    int values = 0;
    if (!references.isEmpty()) {
      for (final long key : references.keySet()) {
        final int slot = StorageEngineReader.recordPageOffset(key);
        if (opened.hasOverflowValue(slot)) {
          values++;
        } else if (opened.covers(slot)) {
          throw RowPageImage.disagree(pageKey, slot);
        }
      }
    }
    if (values != opener.overflowValues()) {
      int slot = 0;
      while (!opened.hasOverflowValue(slot)
          || references.containsKey((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot)) {
        slot++;
      }
      throw RowPageImage.disagree(pageKey, slot);
    }
    checkLabels(pageKey, opened, references);
  }

  /** Each label beside the rows is that of a record that only an overflow page has. */
  private void checkLabels(final long pageKey, final RowPage opened, final Map<Long, PageReference> references) {
    final LabelsBesideRows beside = labels;
    for (int index = 0; beside != null && index < beside.count(); index++) {
      final int slot = beside.slot(index);
      if (!references.containsKey((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot) || opened.covers(slot)) {
        throw RowPageImage.disagree(pageKey, slot);
      }
    }
  }

  /** Whether every record is a row of an opened page. A page merged with slotted fragments has slots besides. */
  boolean hasRowsAlone() {
    return rows != null && rest == null;
  }

  void close() {
    final RowPage open = rows;
    if (open != null) {
      open.close();
      rows = null;
    }
    final MemorySegment body = image;
    if (body != null) {
      RowFrames.release(body);
      image = null;
    }
    if (rest != null) {
      rest.close();
    }
  }

  long retainedBytes() {
    final RowPage open = rows;
    final MemorySegment body = image;
    return (open != null
        ? open.frameBytes()
        : 0)
        + (body != null
            ? body.byteSize()
            : 0)
        + (rest != null
            ? rest.getActualMemorySize()
            : 0)
        + (labels != null
            ? labels.retainedBytes()
            : 0);
  }

  boolean holdsFrameOfClass(final int classIdx) {
    final RowPage open = rows;
    final MemorySegment body = image;
    return open != null && FrameSlotAllocator.indexForSize(open.frameBytes()) == classIdx
        || body != null && FrameSlotAllocator.indexForSize(body.byteSize()) == classIdx
        || rest != null && rest.holdsFrameOfClass(classIdx);
  }

  // ==================== FRAGMENTS ====================

  /**
   * Merge the fragments of a page of which at least one has rows (FMT-272, rule 6). What the newest
   * fragment says of a slot counts: a row, a slot, a removed marker or an overflow page. Rows stay rows;
   * the slots of slotted fragments go into a page of their own beside them.
   *
   * @param fragments opened fragments of one page, newest first. They stay as they are
   * @param revision the revision the merged page is read for
   * @param shapes the shape table of that revision
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings({"java:S1181", "java:S3776"})
  static KeyValueLeafPage merge(final List<? extends KeyValuePage<?>> fragments, final int revision,
      final ShapeTable shapes) {
    final KeyValueLeafPage newest = (KeyValueLeafPage) fragments.getFirst();
    final long pageKey = newest.getPageKey();
    final Map<Long, PageReference> references = new ConcurrentHashMap<>();
    final List<RowPage> pages = new ArrayList<>(fragments.size());
    final long[] live = new long[fragments.size() * WORDS];
    final long[] taken = new long[WORDS];
    final long[] says = new long[WORDS]; // by any fragment so far, the one at hand included
    final boolean fits = bodyBytes(fragments) <= RowPageOpener.MAX_MERGED_BYTES;
    KeyValueLeafPage rest = null;
    LabelsBesideRows labels = null;
    try {
      for (int i = 0; i < fragments.size(); i++) {
        final KeyValueLeafPage fragment = (KeyValueLeafPage) fragments.get(i);
        if (fragment.getPageKey() != pageKey) {
          throw new IllegalArgumentException(
              "Fragment " + i + " of page " + pageKey + " is one of page " + fragment.getPageKey());
        }
        final RowPage rows = fits
            ? fragment.rows()
            : null; // and the slots that the page then makes of its rows are copied
        if (rows != null) {
          rows.addCoveredTo(says);
          for (int word = 0; word < WORDS; word++) {
            live[pages.size() * WORDS + word] = says[word] & ~taken[word];
          }
          pages.add(rows);
        } else {
          if (rest == null) {
            rest = new KeyValueLeafPage(pageKey, newest.getIndexType(), newest.resourceConfig(), revision, null,
                null, false);
          }
          VersioningType.copySlotsNotTaken(fragment, rest, taken, says);
        }
        if (rows != null && fragment.getSideSlotCount() != 0) {
          if (labels == null) {
            labels = new LabelsBesideRows();
          }
          fragment.addLabelsBesideTo(labels, taken);
        }
        for (final Map.Entry<Long, PageReference> entry : fragment.getReferencesMap().entrySet()) {
          final int slot = StorageEngineReader.recordPageOffset(entry.getKey());
          if ((taken[slot >>> 6] >>> slot & 1) == 0) {
            references.put(entry.getKey(), entry.getValue());
            says[slot >>> 6] |= 1L << slot;
          }
        }
        for (int word = 0; word < WORDS; word++) {
          taken[word] |= says[word];
        }
      }
      if (rest != null) {
        // A slot that found no room in the frame is in an overflow page that only this page knows.
        references.putAll(rest.getReferencesMap());
      }
      final RowPage rows = pages.isEmpty()
          ? null
          : RowPageOpener.current().merge(pages, shapes, live);
      if (rows == null) {
        return slotted(newest, revision, references, rest, labels);
      }
      if (rest != null) {
        if (rest.getSideSlotCount() != 0) {
          if (labels == null) {
            labels = new LabelsBesideRows();
          }
          rest.moveLabelsTo(labels);
        }
        rest.shrinkFrame();
      }
      return KeyValueLeafPage.ofRows(pageKey, revision, newest.resourceConfig(), references,
          new RowLeaf(rows, rest, labels));
    } catch (final RuntimeException | Error failure) {
      if (rest != null) {
        rest.close();
      }
      throw failure;
    }
  }

  private static long bodyBytes(final List<? extends KeyValuePage<?>> fragments) {
    long bytes = 0;
    for (final KeyValuePage<?> fragment : fragments) {
      final RowPage rows = ((KeyValueLeafPage) fragment).rows();
      if (rows != null) {
        bytes += rows.usedBytes();
      }
    }
    return bytes;
  }

  /** What is left when newer fragments hide every row. */
  private static KeyValueLeafPage slotted(final KeyValueLeafPage newest, final int revision,
      final Map<Long, PageReference> references, final @Nullable KeyValueLeafPage rest,
      final @Nullable LabelsBesideRows labels) {
    final KeyValueLeafPage page = rest != null
        ? rest
        : new KeyValueLeafPage(newest.getPageKey(), newest.getIndexType(), newest.resourceConfig(), revision, null,
            null, false);
    page.getReferencesMap().putAll(references);
    for (int index = 0; labels != null && index < labels.count(); index++) {
      page.publishSideSlot(labels.slot(index), page.prepareSideSlot(0, labels.image(index), labels.imageLength(index)));
    }
    return page;
  }

  // ==================== THE SLOTS WITHOUT THE SLOTTED FORM (FMT-279) ====================

  /*
   * Each answer is that of the slotted form of the page for the same slot. A slot that no row covers is
   * asked of the slots beside the rows; if they have it not either, the answer is that for an empty slot.
   */

  /** This page, which must be open. */
  RowLeaf requireOpen(final long pageKey) {
    rows(pageKey);
    return this;
  }

  private RowPage open() {
    final RowPage open = rows;
    if (open == null) {
      throw new IllegalStateException("The row page is closed");
    }
    return open;
  }

  boolean hasSlot(final int slot) {
    return open().covers(slot) || rest != null && rest.hasSlot(slot);
  }

  int count() {
    return open().coveredSlots() + (rest == null
        ? 0
        : rest.populatedSlotCount());
  }

  long bitmapWord(final int word) {
    final long covered = RowSlots.coveredWord(open(), word);
    return rest == null
        ? covered
        : covered | rest.logicalSlotBitmapWord(word);
  }

  void addSlotsTo(final long[] bitmap) {
    for (int word = 0; word < WORDS; word++) {
      bitmap[word] |= bitmapWord(word);
    }
  }

  int kind(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.directoryKind(page, run, slot)
        : rest == null
            ? 0
            : rest.getSlotNodeKindId(slot);
  }

  boolean isRemovedMarker(final int slot) {
    final int kind = open().kind(slot);
    return kind == 0
        ? rest != null && rest.isRemovedMarker(slot)
        : kind == RowRecord.REMOVED;
  }

  long parentKey(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.parentKey(page, run, slot)
        : rest == null
            ? -1
            : rest.getSlotParentKey(slot);
  }

  int nameKey(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.nameKey(page, run, slot)
        : rest == null
            ? -1
            : rest.getObjectKeyNameKeyFromSlot(slot);
  }

  long pathNodeKey(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.pathNodeKey(page, run, slot)
        : rest == null
            ? -1
            : rest.getObjectKeyPathNodeKeyFromSlot(slot, nodeKey(slot));
  }

  private long nodeKey(final int slot) {
    return (open().pageKey() << Constants.NDP_NODE_COUNT_EXPONENT) + slot;
  }

  long firstChildKey(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.firstChildKey(page, run, slot)
        : rest == null
            ? -1
            : rest.getFusedObjectNamedStructuralFirstChildKeyFromSlot(slot);
  }

  /** The first child of a named object or array, -1 for a record that is none. */
  long firstChildKeyOfField(final int slot) {
    return KeyValueLeafPage.isFusedStructuralKindId(kind(slot))
        ? firstChildKey(slot)
        : -1;
  }

  long lastChildKey(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.lastChildKey(page, run, slot)
        : rest == null
            ? -1
            : rest.getFusedObjectNamedStructuralLastChildKeyFromSlot(slot);
  }

  long childCount(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.childCount(page, run, slot)
        : rest == null
            ? -1
            : rest.getFusedObjectNamedStructuralChildCountFromSlot(slot);
  }

  /** {@link KeyValueLeafPage#bulkDecodeObjectKeyColumns}; {@code paths} may be {@code null}. */
  void fieldKeys(final int[] slots, final int count, final long @Nullable [] paths, final long[] parents,
      final long[] firstChildren) {
    for (int i = 0; i < count; i++) {
      final int slot = slots[i];
      final boolean named = KeyValueLeafPage.isFusedAnyObjectNamedKindId(kind(slot));
      if (paths != null) {
        paths[i] = named
            ? pathNodeKey(slot)
            : -1;
      }
      parents[i] = named
          ? parentKey(slot)
          : -1;
      firstChildren[i] = firstChildKeyOfField(slot);
    }
  }

  boolean booleanValue(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.booleanValue(page, run, slot)
        : rest != null && rest.getFusedObjectNamedBooleanValueFromSlot(slot);
  }

  long integerValue(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.integerValue(page, run, slot)
        : rest == null
            ? RowSlots.NO_INTEGER
            : rest.getFusedObjectNamedNumberValueLongFromSlot(slot);
  }

  boolean isDecimal(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.valueClass(page, run, slot) == ValueClass.NUMBER_BYTES && RowSlots.isDecimal(page, run, slot)
        : rest != null && rest.isFusedObjectNamedNumberDecimalSlot(slot);
  }

  long decimalValue(final int slot, final int[] scaleOut) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    if (run < 0 && RowSlots.valueClass(page, run, slot) == ValueClass.NUMBER_BYTES) {
      return RowSlots.decimalValue(page, run, slot, scaleOut);
    }
    if (run >= 0 && rest != null) {
      return rest.getFusedObjectNamedNumberValueDecimalFromSlot(slot, scaleOut);
    }
    scaleOut[0] = KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE;
    return 0;
  }

  double doubleValue(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    if (run >= 0) {
      return rest == null
          ? Double.NaN
          : rest.getFusedObjectNamedNumberValueDoubleFromSlot(slot);
    }
    return switch (RowSlots.valueClass(page, run, slot)) {
      case ValueClass.DOUBLE -> Double.longBitsToDouble(RowSlots.doubleBits(page, run, slot));
      case ValueClass.NUMBER_BYTES -> RowSlots.doubleValue(page, run, slot);
      default -> Double.NaN;
    };
  }

  /** Whether the stored bytes of a text are coded: those of a row are not. */
  boolean isCompressed(final int slot) {
    return !open().covers(slot) && rest != null && rest.isFusedObjectNamedStringValueCompressed(slot);
  }

  byte @Nullable [] storedBytes(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.text(page, run, slot)
        : rest == null
            ? null
            : rest.readFusedObjectNamedStringStoredBytes(slot);
  }

  int copyStoredBytes(final int slot, final byte[] target) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    if (run >= 0) {
      return rest == null
          ? -1
          : rest.copyFusedObjectNamedStringStoredBytes(slot, target);
    }
    if (RowSlots.hasOverflowValue(page, run, slot)) {
      return -1;
    }
    final int length = page.copyText(RowSlots.valueReference(page, run, slot), target);
    return length < 0
        ? -1 - length // it does not fit
        : length;
  }

  /** {@link KeyValueLeafPage#readFusedObjectNamedStringBytes}, which has no answer for an empty text. */
  byte @Nullable [] fieldText(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    if (run >= 0) {
      return rest == null
          ? null
          : rest.readFusedObjectNamedStringBytes(slot);
    }
    final byte[] text = RowSlots.text(page, run, slot);
    return text == null || text.length == 0
        ? null
        : text;
  }

  /** The text of an array element, {@code null} for a slot that has none. */
  byte @Nullable [] elementText(final int slot) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    if (run >= 0) {
      return rest == null
          ? null
          : rest.readStringValueBytes(slot);
    }
    return RowSlots.directoryKind(page, run, slot) == (NodeKind.STRING_VALUE.getId() & 0xFF)
        ? RowSlots.text(page, run, slot)
        : null;
  }

  /** Whether the slot has a record of this kind whose value is in an overflow page. */
  boolean isOverflowValue(final int slot, final int kind) {
    final RowPage page = open();
    final long run = RowSlots.run(page, slot);
    return run < 0
        ? RowSlots.directoryKind(page, run, slot) == kind && RowSlots.hasOverflowValue(page, run, slot)
        : rest != null && rest.hasOverflowForm(slot, kind);
  }

  int[] nameKeys() {
    final int[] ofRows = RowSlots.nameKeys(open());
    if (rest == null) {
      return ofRows;
    }
    final int[] others = rest.getDistinctObjectKeyNameKeys();
    final int[] all = Arrays.copyOf(ofRows, ofRows.length + others.length);
    int count = ofRows.length;
    for (final int name : others) {
      int at = 0;
      while (at < ofRows.length && ofRows[at] != name) {
        at++;
      }
      if (at == ofRows.length) {
        all[count++] = name;
      }
    }
    return Arrays.copyOf(all, count);
  }

  int[] slotsOfName(final int nameKey) {
    final long[] bitmap = SLOTS_OF_NAME.get();
    Arrays.fill(bitmap, 0);
    int count = RowSlots.addSlotsOfName(open(), nameKey, bitmap);
    if (rest != null) {
      final int[] others = rest.getObjectKeySlotsForNameKey(nameKey);
      for (final int slot : others) {
        bitmap[slot >>> 6] |= 1L << slot;
      }
      count += others.length;
    }
    final int[] slots = new int[count];
    int at = 0;
    for (int word = 0; word < WORDS; word++) {
      for (long there = bitmap[word]; there != 0; there &= there - 1) {
        slots[at++] = (word << 6) + Long.numberOfTrailingZeros(there);
      }
    }
    return slots;
  }

  // ==================== THE SLOTTED FORM ====================

  /** The working memory of an expansion, one per thread. */
  private static final class Expander {
    // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
    // allocates it again.
    @SuppressWarnings("java:S5164")
    private static final ThreadLocal<Expander> SCRATCH = ThreadLocal.withInitial(Expander::new);

    private byte[] body = new byte[0];
    private byte[] recordBytes = new byte[0];
    private byte[] heap = new byte[1 << 16];
    private int heapEnd;
    /** For each slot the place in the heap, or -1. */
    private final int[] placeOf = new int[PageLayout.SLOT_COUNT];
    private final int[] lengthOf = new int[PageLayout.SLOT_COUNT];
    private final int[] kindOf = new int[PageLayout.SLOT_COUNT];

    private int reserve(final int slot, final int bytes, final int kind) {
      heap = ScratchBytes.withRoom(heap, heapEnd + bytes);
      final int at = heapEnd;
      placeOf[slot] = at;
      lengthOf[slot] = bytes;
      kindOf[slot] = kind;
      heapEnd += bytes;
      return at;
    }

    private void clear() {
      Arrays.fill(placeOf, -1);
      heapEnd = 0;
    }

    /**
     * @param wanted the slots to take, {@code null} for all
     * @param withLabels whether each record gets its label behind it, and the length of that
     */
    private void addRows(final RowPage rows, final long @Nullable [] wanted, final boolean withLabels) {
      for (int fragment = 0; fragment < rows.fragments(); fragment++) {
        body = ScratchBytes.withRoom(body, rows.bodyBytes(fragment) + Long.BYTES);
        final RowPageDecoder decoder = RowPageDecoder.current();
        decoder.decode(rows, fragment, body);
        for (int i = 0; i < decoder.records(); i++) {
          final int slot = decoder.slot(i);
          if (wanted != null && (wanted[slot >>> 6] >>> slot & 1) == 0 || rows.fragmentOf(slot) != fragment) {
            continue;
          }
          recordBytes = ScratchBytes.withRoom(recordBytes, decoder.maxBytes(i));
          final int length = decoder.writeRecord(i, recordBytes);
          final int label = withLabels
              ? decoder.labelLength(i) + PageLayout.DEWEY_ID_TRAILER_SIZE
              : 0;
          final int at = reserve(slot, length + label, decoder.directoryKind(i)); // may replace the heap
          System.arraycopy(recordBytes, 0, heap, at, length);
          if (withLabels) {
            addLabel(decoder, i, at + length);
          }
        }
      }
    }

    private void addLabel(final RowPageDecoder decoder, final int recordIndex, final int at) {
      final int length = decoder.labelLength(recordIndex);
      if (length > 0) {
        decoder.copyLabel(recordIndex, heap, at);
      }
      heap[at + length] = (byte) length;
      heap[at + length + 1] = (byte) (length >>> Byte.SIZE);
    }

    /**
     * Name the records in the directory of a frame that has the heap from {@code base} on.
     *
     * @return their number
     */
    private int publish(final MemorySegment frame, final int base) {
      int count = 0;
      for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
        if (placeOf[slot] >= 0) {
          PageLayout.setDirEntry(frame, slot, base + placeOf[slot], lengthOf[slot], kindOf[slot]);
          PageLayout.markSlotPopulated(frame, slot);
          count++;
        }
      }
      return count;
    }

    private void addSlots(final KeyValueLeafPage page) {
      final MemorySegment slots = page.getSlottedPage();
      final OverflowSlotSidecar sidecar = page.overflowSlotSidecar();
      for (final int slot : page.populatedSlots()) {
        add(slots, PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slots, slot)),
            PageLayout.getDirDataLength(slots, slot), slot, PageLayout.getDirNodeKindId(slots, slot));
      }
      if (sidecar != null) {
        for (int word = 0; word < WORDS; word++) {
          for (long there = sidecar.bitmapWord(word); there != 0; there &= there - 1) {
            final int slot = (word << 6) + Long.numberOfTrailingZeros(there);
            add(sidecar.segment(slot), sidecar.offset(slot), sidecar.imageLength(slot), slot, sidecar.kind(slot));
          }
        }
      }
    }

    private void add(final MemorySegment source, final long offset, final int length, final int slot,
        final int kind) {
      final int at = reserve(slot, length, kind);
      MemorySegment.copy(source, ValueLayout.JAVA_BYTE, offset, heap, at, length);
    }
  }

  /**
   * Take rows into the calling thread's memory in the form of slots.
   *
   * @param wanted the slots to take, 16 words
   * @param withLabels whether the records of the resource end with their labels
   * @return the bytes of the records, for {@link #copyTaken}
   */
  int take(final long pageKey, final long[] wanted, final boolean withLabels) {
    final Expander expander = Expander.SCRATCH.get();
    expander.clear();
    expander.addRows(rows(pageKey), wanted, withLabels);
    return expander.heapEnd;
  }

  /**
   * Put what {@link #take} took into a frame that has none of these slots.
   *
   * @param heapEnd the end of the heap of the frame, behind which there is room for it
   * @return the number of records
   */
  static int copyTaken(final MemorySegment frame, final int heapEnd) {
    final Expander expander = Expander.SCRATCH.get();
    MemorySegment.copy(expander.heap, 0, frame, ValueLayout.JAVA_BYTE, PageLayout.heapAbsoluteOffset(heapEnd),
        expander.heapEnd);
    return expander.publish(frame, heapEnd);
  }

  /**
   * Make a slotted frame of the rows and the slots beside them, record by record as they were before the
   * page was encoded. It has room for all of them, also when that is more than a page that is written may
   * have: rows are merged from several fragments, each of which had such a page of its own.
   *
   * @return a frame of the allocator, which the caller owns
   */
  MemorySegment expand(final long pageKey, final int revision, final boolean areDeweyIDsStored,
      final MemorySegmentAllocator allocator) {
    final RowPage open = rows(pageKey);
    final Expander expander = Expander.SCRATCH.get();
    expander.clear();
    expander.addRows(open, null, areDeweyIDsStored);
    if (rest != null) {
      expander.addSlots(rest);
    }
    final MemorySegment frame =
        allocator.allocate(Math.max(PageLayout.INITIAL_PAGE_SIZE, PageLayout.HEAP_START + expander.heapEnd));
    PageLayout.initializePage(frame, pageKey, revision, IndexType.DOCUMENT.getID(), areDeweyIDsStored);
    MemorySegment.copy(expander.heap, 0, frame, ValueLayout.JAVA_BYTE, PageLayout.HEAP_START, expander.heapEnd);
    PageLayout.setPopulatedCount(frame, expander.publish(frame, 0));
    PageLayout.setHeapEnd(frame, expander.heapEnd);
    PageLayout.setHeapUsed(frame, expander.heapEnd);
    EXPANDED.increment();
    return frame;
  }
}
