/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.IOStorage;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.node.Bytes;
import io.sirix.page.interfaces.Page;
import io.sirix.page.interfaces.PageFragmentKey;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Every page a closed resource holds in its data file, and whether a committed revision reaches it.
 *
 * <p>
 * The census reads the frames of the file by itself and follows the references the pages store, so
 * it knows nothing about the writer. A page no revision root reaches is <em>dead</em>: a flush
 * wrote it before the commit, and no reader can ever ask for it.
 */
public final class StoredPageCensus {

  /** One stored page. */
  public static final class StoredPage {
    /** Where the frame starts: the key a reference names it by. */
    public final long offset;
    /** Bytes of the frame, its length field and the zeros up to the next frame included. */
    public final int bytes;
    public final PageKind kind;
    /** The index of a record page or HOT leaf; for an overflow page the one of a page that names it. */
    public IndexType index;
    /** The key of a record page or HOT leaf, otherwise -1. */
    public final long pageKey;
    /** Records a record page holds inline. */
    public final int inlineRecords;
    /** Overflow pages this record page names. */
    public final int overflowRecords;
    /** How many revision roots stand in the file before this page: the commit that wrote it, from 0. */
    public final int commit;
    private final long[] targets;
    private boolean live;

    private StoredPage(final long offset, final int bytes, final PageKind kind, final IndexType index,
        final long pageKey, final int inlineRecords, final int overflowRecords, final int commit,
        final long[] targets) {
      this.offset = offset;
      this.bytes = bytes;
      this.kind = kind;
      this.index = index;
      this.pageKey = pageKey;
      this.inlineRecords = inlineRecords;
      this.overflowRecords = overflowRecords;
      this.commit = commit;
      this.targets = targets;
    }

    /** Whether a committed revision reaches the page. */
    public boolean isLive() {
      return live;
    }

    /** What the page is, for a table: its kind, and the index it belongs to. */
    public String position() {
      return index == null
          ? kind.name()
          : kind.name() + ' ' + index.name();
    }
  }

  private final List<StoredPage> pages;

  private StoredPageCensus(final List<StoredPage> pages) {
    this.pages = pages;
  }

  /**
   * @param resource the directory of a resource no writer has open
   */
  public static StoredPageCensus of(final Path resource) throws IOException {
    final ResourceConfiguration configuration = ResourceConfiguration.deserialize(resource);
    final PagePersister persister = new PagePersister();
    final List<StoredPage> pages = new ArrayList<>();
    final Long2IntOpenHashMap byOffset = new Long2IntOpenHashMap();
    byOffset.defaultReturnValue(-1);
    try (FileChannel file = FileChannel.open(resource.resolve("data").resolve("sirix.data"), StandardOpenOption.READ)) {
      final long size = file.size();
      final ByteBuffer head = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      long offset = IOStorage.DATA_REGION_START;
      int commit = 0;
      while (offset + Integer.BYTES <= size) {
        head.clear();
        readFully(file, head, offset);
        final int length = head.getInt(0);
        if (length == 0) {
          // Zeros behind the last frame, or between the frames of two transactions.
          offset += Writer.PAGE_FRAGMENT_BYTE_ALIGN;
          continue;
        }
        final ByteBuffer stored = ByteBuffer.allocate(length);
        readFully(file, stored, offset + Integer.BYTES);
        final long next = offset + Integer.BYTES + length + Writer.PAGE_FRAGMENT_BYTE_ALIGN - 1
            & -(long) Writer.PAGE_FRAGMENT_BYTE_ALIGN;
        final StoredPage page = decode(persister, configuration, decompress(configuration, stored.array()), offset,
            (int) (next - offset), commit);
        byOffset.put(offset, pages.size());
        pages.add(page);
        if (page.kind == PageKind.REVISIONROOTPAGE) {
          commit++;
        }
        offset = next;
      }
    }
    final StoredPageCensus census = new StoredPageCensus(pages);
    census.mark(byOffset);
    return census;
  }

  private static void readFully(final FileChannel file, final ByteBuffer target, final long offset) throws IOException {
    while (target.hasRemaining()) {
      if (file.read(target, offset + target.position()) < 0) {
        throw new EOFException("the frame at " + offset + " ends behind the file");
      }
    }
  }

  private static byte[] decompress(final ResourceConfiguration configuration, final byte[] frame) throws IOException {
    final ByteHandler handler = configuration.byteHandlePipeline;
    if (handler.supportsMemorySegments()) {
      try (Arena arena = Arena.ofConfined()) {
        final MemorySegment input = arena.allocate(frame.length + Long.BYTES, Long.BYTES);
        MemorySegment.copy(frame, 0, input, ValueLayout.JAVA_BYTE, 0L, frame.length);
        try (ByteHandler.DecompressionResult result = handler.decompressScoped(input.asSlice(0, frame.length))) {
          return result.segment().toArray(ValueLayout.JAVA_BYTE);
        }
      }
    }
    try (InputStream in = handler.deserialize(new ByteArrayInputStream(frame))) {
      return in.readAllBytes();
    }
  }

  private static StoredPage decode(final PagePersister persister, final ResourceConfiguration configuration,
      final byte[] image, final long offset, final int bytes, final int commit) throws IOException {
    final PageKind kind = PageKind.getKind(image[0]);
    final Page page = persister.deserializePage(configuration, Bytes.wrapForRead(image), SerializationType.DATA);
    try {
      final LongArrayList targets = new LongArrayList();
      for (final PageReference reference : page instanceof OverflowPage
          ? List.<PageReference>of()
          : page.getReferences()) {
        if (reference == null || reference.getKey() < 0) {
          continue;
        }
        targets.add(reference.getKey());
        for (final PageFragmentKey fragment : reference.getPageFragments()) {
          targets.add(fragment.key());
        }
      }
      IndexType index = null;
      long pageKey = -1;
      int inline = 0;
      int overflow = 0;
      if (page instanceof KeyValueLeafPage leaf) {
        index = leaf.getIndexType();
        pageKey = leaf.getPageKey();
        inline = leaf.populatedSlots().length;
        overflow = targets.size();
      } else if (page instanceof HOTLeafPage leaf) {
        index = leaf.getIndexType();
        pageKey = leaf.getPageKey();
      }
      return new StoredPage(offset, bytes, kind, index, pageKey, inline, overflow, commit, targets.toLongArray());
    } finally {
      if (page instanceof AutoCloseable) {
        page.close();
      }
    }
  }

  private void mark(final Long2IntOpenHashMap byOffset) {
    final LongArrayList open = new LongArrayList();
    for (final StoredPage page : pages) {
      if (page.kind == PageKind.REVISIONROOTPAGE) {
        page.live = true;
        open.add(page.offset);
      }
      if (page.index != null) {
        for (final long target : page.targets) {
          final int named = byOffset.get(target);
          if (named >= 0 && pages.get(named).kind == PageKind.OVERFLOWPAGE) {
            pages.get(named).index = page.index;
          }
        }
      }
    }
    while (!open.isEmpty()) {
      final StoredPage page = pages.get(byOffset.get(open.removeLong(open.size() - 1)));
      for (final long target : page.targets) {
        final int named = byOffset.get(target);
        if (named < 0) {
          throw new IllegalStateException("the " + page.position() + " at " + page.offset + " names a page at " + target
              + ", where no frame starts");
        }
        final StoredPage next = pages.get(named);
        if (!next.live) {
          next.live = true;
          open.add(target);
        }
      }
    }
  }

  /** All pages in the order in which they were written. */
  public List<StoredPage> pages() {
    return pages;
  }

  /**
   * Bytes of the pages of one kind and index; {@code live} chooses the reachable or the dead ones.
   */
  public long bytes(final PageKind kind, final IndexType index, final boolean live) {
    long sum = 0;
    for (final StoredPage page : pages) {
      if (page.kind == kind && page.index == index && page.live == live) {
        sum += page.bytes;
      }
    }
    return sum;
  }

  /**
   * Number of the pages of one kind and index; {@code live} chooses the reachable or the dead ones.
   */
  public int count(final PageKind kind, final IndexType index, final boolean live) {
    int count = 0;
    for (final StoredPage page : pages) {
      if (page.kind == kind && page.index == index && page.live == live) {
        count++;
      }
    }
    return count;
  }

  /** One line per position: pages and bytes, live and dead. */
  public String table() {
    final Map<String, long[]> positions = new TreeMap<>();
    final long[] sum = new long[4];
    for (final StoredPage page : pages) {
      final long[] position = positions.computeIfAbsent(page.position(), ignored -> new long[4]);
      final int column = page.live
          ? 0
          : 2;
      position[column]++;
      position[column + 1] += page.bytes;
      sum[column]++;
      sum[column + 1] += page.bytes;
    }
    positions.put("~ all", sum);
    final StringBuilder table =
        new StringBuilder(String.format("%-36s %9s %13s %9s %13s%n", "page", "live", "bytes", "dead", "bytes"));
    positions.forEach((name, position) -> table.append(
        String.format("%-36s %9d %13d %9d %13d%n", name, position[0], position[1], position[2], position[3])));
    return table.toString();
  }

  /** Prints the table of each resource directory it is given. */
  public static void main(final String[] arguments) throws IOException {
    for (final String argument : arguments) {
      System.out.println(argument);
      System.out.print(of(Path.of(argument)).table());
    }
    System.exit(0);
  }
}
