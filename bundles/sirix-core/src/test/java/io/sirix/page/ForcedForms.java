/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowPageModel;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Has the writers of this process give each document page the form that a test wants, and counts what they
 * store. The pages go the way that every page goes; only the answer of FMT-265 is put in its place.
 */
public final class ForcedForms implements AutoCloseable {

  /** Which pages get the row form if they have one. The others keep the slotted form. */
  @FunctionalInterface
  public interface Choice {
    boolean takesRows(long pageKey, int revision);

    /** The shapes a page is encoded with; others than those of the store make a damaged page. */
    default ShapeAppender shapes(final long pageKey, final ShapeAppender ofTheStore) {
      return ofTheStore;
    }

    /** What is stored in place of the image of a row page, with a checksum that fits. */
    default byte[] image(final long pageKey, final int revision, final byte[] image, final ShapeTable shapes) {
      return image;
    }
  }

  private static final AtomicLong ROW_PAGES = new AtomicLong();
  private static final AtomicLong ROW_PAGES_OF_COMPRESSED_TEXTS = new AtomicLong();
  private static final AtomicLong SLOTTED_PAGES = new AtomicLong();
  private static final AtomicLong BOTH_FORMS = new AtomicLong();
  private static final Map<String, Integer> DECLINED = new TreeMap<>();
  /** How many row pages have a column of each packed form (FMT-278). */
  private static final Map<String, Integer> PACKED = new TreeMap<>();
  private static volatile boolean countsPacked;

  private ForcedForms() {}

  /** Give pages the form that {@code choice} says. */
  public static ForcedForms on(final Choice choice) {
    return put(new Counting() {
      @Override
      public int form(final long pageKey, final int revision) {
        return choice.takesRows(pageKey, revision)
            ? 1
            : -1;
      }

      @Override
      public void change(final KeyValueLeafPage page, final BytesOut<?> image, final long start,
          final ShapeAppender shapes) {
        super.change(page, image, start, shapes);
        final ShapeAppender others = choice.shapes(page.getPageKey(), shapes);
        final byte[] all = image.toByteArray();
        byte[] stored = Arrays.copyOfRange(all, Math.toIntExact(start), all.length);
        if (others != shapes) {
          stored = RowPageRoundTrip.encode(RowPageFixture.CONFIG, page, others);
        }
        stored = choice.image(page.getPageKey(), page.getRevision(), stored, others.table());
        image.writePosition(start);
        image.write(stored);
      }
    });
  }

  /** Every page of a document that has a row form gets it. */
  public static ForcedForms rows() {
    return on((_, _) -> true);
  }

  /** Every page keeps the slotted form. */
  public static ForcedForms slotted() {
    return on((_, _) -> false);
  }

  /** The writers choose as they always do, and what they choose is counted. */
  public static ForcedForms counted() {
    return put(new Counting() {
      @Override
      public int form(final long pageKey, final int revision) {
        return 0;
      }
    });
  }

  /** Read each row page that is stored from here on with a second decoder, for {@link #packedColumns()}. */
  public ForcedForms countingPacked(final boolean counts) {
    countsPacked = counts;
    return this;
  }

  private static void countPacked(final KeyValueLeafPage page, final ShapeAppender shapes) {
    final RowPageEncoder encoder = RowPageEncoder.current();
    for (final String section : RowPageModel.read(Arrays.copyOf(encoder.body(), encoder.bodyBytes()),
        page.getPageKey(), ShapeFixture.shapes(shapes.table())).sections) {
      if (section.startsWith("numbers") || section.startsWith("letters")) {
        synchronized (PACKED) {
          PACKED.merge(section, 1, Integer::sum);
        }
      }
    }
  }

  private static ForcedForms put(final DocumentPageForms.Rule rule) {
    assertNull(DocumentPageForms.ruleOfTests, "forms are forced already");
    DocumentPageForms.ruleOfTests = rule;
    return new ForcedForms();
  }

  @Override
  public void close() {
    DocumentPageForms.ruleOfTests = null;
    countsPacked = false;
  }

  private abstract static class Counting implements DocumentPageForms.Rule {
    @Override
    public void change(final KeyValueLeafPage page, final BytesOut<?> image, final long start,
        final ShapeAppender shapes) {
      if (countsPacked) {
        countPacked(page, shapes);
      }
    }

    @Override
    public void stored(final KeyValueLeafPage page, final boolean rows, final @Nullable String declined,
        final boolean both) {
      if (both) {
        BOTH_FORMS.incrementAndGet();
      }
      if (rows && page.getFsstSymbolTable() != null) {
        ROW_PAGES_OF_COMPRESSED_TEXTS.incrementAndGet();
      }
      (rows
          ? ROW_PAGES
          : SLOTTED_PAGES).incrementAndGet();
      if (declined != null) {
        synchronized (DECLINED) {
          DECLINED.merge(declined, 1, Integer::sum);
        }
      }
    }
  }

  public static long rowPages() {
    return ROW_PAGES.get();
  }

  /** Row pages whose texts the writer had compressed with FSST, and that have them as they were. */
  public static long rowPagesOfCompressedTexts() {
    return ROW_PAGES_OF_COMPRESSED_TEXTS.get();
  }

  public static long slottedPages() {
    return SLOTTED_PAGES.get();
  }

  /** Pages that were encoded in both forms before it was known which one they take. */
  public static long bothForms() {
    return BOTH_FORMS.get();
  }

  public static long expandedPages() {
    return RowLeaf.expandedPages();
  }

  public static Map<String, Integer> packedColumns() {
    synchronized (PACKED) {
      return new TreeMap<>(PACKED);
    }
  }

  public static Map<String, Integer> declined() {
    synchronized (DECLINED) {
      return new TreeMap<>(DECLINED);
    }
  }

  /** A page that opens and has a record with a link that is none, and the slots of such a record and of others. */
  public record DamagedLink(byte[] image, int slot, int[] whole) {}

  /**
   * Change one bit of a row page so that the links of a record cannot be read, while the page opens and at least
   * {@code whole} of its other records can be read as before.
   */
  public static DamagedLink withDamagedLink(final byte[] image, final ShapeTable shapes, final int whole) {
    final RowRecord reader = new RowRecord();
    for (int bit = 3 * Byte.SIZE; bit < image.length * Byte.SIZE; bit++) { // behind the page kind and the envelope
      final byte[] damaged = image.clone();
      damaged[bit >>> 3] ^= (byte) (1 << (bit & 7));
      final KeyValueLeafPage page;
      try {
        page = RowPageReaderPropertyTest.open(damaged, shapes);
      } catch (final RuntimeException refused) {
        continue;
      }
      final KeyValueLeafPage right = RowPageReaderPropertyTest.open(image, shapes);
      try {
        int slotWithDamage = -1;
        final IntArrayList others = new IntArrayList();
        for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
          if (reader.moveTo(right.rows(), slot) <= 0 || right.rows().kind(slot) == RowRecord.REMOVED) {
            continue;
          }
          final long links = links(reader);
          if (reader.moveTo(page.rows(), slot) <= 0) {
            continue;
          }
          try {
            if (links(reader) == links) {
              others.add(slot);
            }
          } catch (final SirixIOException noLink) {
            slotWithDamage = slot;
          }
        }
        if (slotWithDamage >= 0 && others.size() >= whole) {
          return new DamagedLink(damaged, slotWithDamage, others.toIntArray());
        }
      } finally {
        page.close();
        right.close();
      }
    }
    throw new IllegalStateException("No bit of the page damages a link and nothing else");
  }

  private static long links(final RowRecord record) {
    long hash = record.parentKey();
    hash = hash * 31 + record.rightSiblingKey();
    hash = hash * 31 + record.leftSiblingKey();
    hash = hash * 31 + record.firstChildKey();
    return hash * 31 + record.lastChildKey();
  }

  /** Whether a stored image is a row page, for tests that look into a file. */
  public static boolean isRowPage(final Page page) {
    return page instanceof KeyValueLeafPage leaf && leaf.holdsRows();
  }
}
