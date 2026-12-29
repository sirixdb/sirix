package io.sirix.page;

import io.sirix.api.StorageEngineReader;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.index.IndexType;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.row.RowFrames;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowPageOpener;
import io.sirix.page.row.ScratchBytes;
import io.sirix.page.row.ShapeTable;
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

  private final int bodyBytes;
  private @Nullable MemorySegment image;
  private @Nullable RowPage rows;
  private final @Nullable KeyValueLeafPage rest;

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

  private RowLeaf(final RowPage rows, final @Nullable KeyValueLeafPage rest) {
    this.bodyBytes = 0;
    this.rows = rows;
    this.rest = rest;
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

  @Nullable KeyValueLeafPage rest() {
    return rest;
  }

  /** Check the page and make it readable. */
  void open(final long pageKey, final ShapeTable shapes, final Map<Long, PageReference> references) {
    final MemorySegment body = image;
    if (body == null) {
      return;
    }
    final RowPageOpener opener = RowPageOpener.current();
    final RowPage opened = opener.open(body, bodyBytes, pageKey, shapes);
    image = null;
    rows = opened;
    // Each reference is that of an overflow value or of a slot without a row, and no value lacks one.
    int values = 0;
    for (final long key : references.keySet()) {
      final int slot = StorageEngineReader.recordPageOffset(key);
      if (opened.hasOverflowValue(slot)) {
        values++;
      } else if (opened.covers(slot)) {
        throw RowPageImage.disagree(pageKey, slot);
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
  }

  /** Whether every record is a row of an opened page. A page merged with slotted fragments has slots besides. */
  boolean hasRowsAlone() {
    return rows != null && rest == null;
  }

  /** The records of the page, removed markers and those that are only in an overflow page included. */
  int size(final long pageKey, final Map<Long, PageReference> references) {
    final RowPage open = rows(pageKey);
    int count = open.coveredSlots();
    if (rest != null) {
      count += rest.populatedSlotCount();
    }
    for (final long key : references.keySet()) {
      final int slot = StorageEngineReader.recordPageOffset(key);
      if (!open.covers(slot) && (rest == null || !rest.hasSlot(slot))) {
        count++;
      }
    }
    return count;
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
        return slotted(newest, revision, references, rest);
      }
      if (rest != null) {
        rest.shrinkFrame();
      }
      return KeyValueLeafPage.ofRows(pageKey, revision, newest.resourceConfig(), references,
          new RowLeaf(rows, rest));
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
      final Map<Long, PageReference> references, final @Nullable KeyValueLeafPage rest) {
    final KeyValueLeafPage page = rest != null
        ? rest
        : new KeyValueLeafPage(newest.getPageKey(), newest.getIndexType(), newest.resourceConfig(), revision, null,
            null, false);
    page.getReferencesMap().putAll(references);
    return page;
  }

  // ==================== THE SLOTTED FORM ====================

  /** The working memory of an expansion, one per thread. */
  private static final class Expander {
    private static final ThreadLocal<Expander> SCRATCH = ThreadLocal.withInitial(Expander::new);

    private byte[] body = new byte[0];
    private byte[] record = new byte[0];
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

    /** @param wanted the slots to take, {@code null} for all */
    private void addRows(final RowPage rows, final long @Nullable [] wanted) {
      for (int fragment = 0; fragment < rows.fragments(); fragment++) {
        final int bytes = rows.bodyBytes(fragment);
        body = ScratchBytes.withRoom(body, bytes + Long.BYTES);
        rows.copyBody(fragment, body);
        final RowPageDecoder decoder = RowPageDecoder.current();
        decoder.decode(body, bytes, rows.pageKey(), rows.shapes());
        for (int i = 0; i < decoder.records(); i++) {
          final int slot = decoder.slot(i);
          if (wanted != null && (wanted[slot >>> 6] >>> slot & 1) == 0 || rows.fragmentOf(slot) != fragment) {
            continue;
          }
          record = ScratchBytes.withRoom(record, decoder.maxBytes(i));
          final int length = decoder.writeRecord(i, record);
          final int at = reserve(slot, length, decoder.directoryKind(i)); // may replace the heap
          System.arraycopy(record, 0, heap, at, length);
        }
      }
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
   * @return the bytes of the records, for {@link #copyTaken}
   */
  int take(final long pageKey, final long[] wanted) {
    final Expander expander = Expander.SCRATCH.get();
    expander.clear();
    expander.addRows(rows(pageKey), wanted);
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
    expander.addRows(open, null);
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
