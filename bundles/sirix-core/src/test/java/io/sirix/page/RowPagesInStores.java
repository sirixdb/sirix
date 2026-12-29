/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.Writer;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.page.interfaces.Page;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Stores document pages in the row form while a page is flushed, for tests of the reader: until there is
 * a writer of row pages, a stored page is decoded once more, encoded, and written in place of the slotted
 * image. {@link io.sirix.access.trx.page.RowPagesSwitch} puts it behind the writers of a process.
 */
public final class RowPagesInStores {

  /** Which pages get the row form if they have one. */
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
  private static final AtomicLong SLOTTED_PAGES = new AtomicLong();
  private static final Map<String, Integer> DECLINED = new TreeMap<>();

  private RowPagesInStores() {}

  public static long rowPages() {
    return ROW_PAGES.get();
  }

  public static long slottedPages() {
    return SLOTTED_PAGES.get();
  }

  public static long expandedPages() {
    return RowLeaf.expandedPages();
  }

  public static synchronized Map<String, Integer> declined() {
    return new TreeMap<>(DECLINED);
  }

  /** A writer that passes everything on to {@code storage} but the pages that get the row form. */
  public static Writer between(final Writer storage, final Supplier<ShapeAppender> shapes, final Choice choice) {
    return (Writer) Proxy.newProxyInstance(Writer.class.getClassLoader(), new Class<?>[] {Writer.class},
        (proxy, method, arguments) -> {
          KeyValueLeafPage substitute = null;
          if ((method.getName().equals("write") || method.getName().equals("writeSpilled"))
              && arguments[2] instanceof KeyValueLeafPage page && page.getIndexType() == IndexType.DOCUMENT) {
            substitute = rowPage((ResourceConfiguration) arguments[0], page, shapes, choice);
            if (substitute != null) {
              arguments[2] = substitute;
            }
          }
          try {
            final Object result = method.invoke(storage, arguments);
            return result == storage
                ? proxy
                : result;
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          } finally {
            if (substitute != null) {
              substitute.close();
            }
          }
        });
  }

  /** The page with its image in the row form as what is to be written, or {@code null}. */
  private static @Nullable KeyValueLeafPage rowPage(final ResourceConfiguration config, final KeyValueLeafPage page,
      final Supplier<ShapeAppender> shapes, final Choice choice) throws IOException {
    if (!choice.takesRows(page.getPageKey(), page.getRevision())) {
      SLOTTED_PAGES.incrementAndGet();
      return null;
    }
    if (!config.byteHandlePipeline.isEmpty()) {
      return declined("its bytes are encrypted, which this helper cannot undo");
    }
    final PagePersister persister = new PagePersister();
    if (page.getCompressedSegment() == null && page.getBytes() == null) {
      persister.serializePage(config, Bytes.elasticOffHeapByteBuffer(), page, SerializationType.DATA);
    }
    final MemorySegment cached = page.getCompressedSegment();
    final byte[] stored = cached != null
        ? cached.toArray(ValueLayout.JAVA_BYTE)
        : page.getBytes().toByteArray();
    final KeyValueLeafPage slotted;
    try {
      slotted = (KeyValueLeafPage) persister.deserializePage(config,
          new MemorySegmentBytesIn(MemorySegment.ofArray(stored)), SerializationType.DATA);
    } catch (final SirixIOException e) {
      if (!String.valueOf(e.getMessage()).contains("carries a global-dictionary tag")) {
        throw e;
      }
      return declined("its texts are numbers in a dictionary that this helper cannot read");
    }
    try {
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      final ShapeAppender appender = choice.shapes(page.getPageKey(), shapes.get());
      final String reason;
      synchronized (appender) {
        reason = RowFormChoice.write(sink, config, slotted, 0, appender, RowPageRoundTrip.ALWAYS);
      }
      if (reason != null) {
        return declined(reason);
      }
      ROW_PAGES.incrementAndGet();
      final KeyValueLeafPage substitute =
          new KeyValueLeafPage(page.getPageKey(), IndexType.DOCUMENT, config, page.getRevision(), null, null);
      substitute.setCompressedSegment(MemorySegment.ofArray(
          choice.image(page.getPageKey(), page.getRevision(), sink.toByteArray(), appender.table())));
      return substitute;
    } finally {
      slotted.close();
    }
  }

  private static synchronized @Nullable KeyValueLeafPage declined(final String reason) {
    SLOTTED_PAGES.incrementAndGet();
    DECLINED.merge(reason, 1, Integer::sum);
    return null;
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
