/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.io.Reader;
import io.sirix.page.DocumentPageForms;
import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeCredits;
import io.sirix.page.row.ShapeTable;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * The shape tables of a resource in memory (FMT-267). One table serves all transactions; those of older
 * revisions share its memory, unless the shapes had to move into larger arrays in between.
 *
 * <p>
 * A table is found by the place and the checksum of its newest page, which a revision root names. So
 * a table of a history that was cut off can never answer for another one, whenever it was read.
 * Nothing is read, and nothing but this object is allocated, before a transaction asks for a table. Then its newest page
 * is read, and the others when somebody needs a shape of them.
 */
public final class ResourceShapes {

  /** The tables of so many revisions are kept besides the newest. */
  private static final int KEPT = 64;

  // Sonar S3077: volatile publishes the table. A table loads its shapes under a lock of its own.
  @SuppressWarnings("java:S3077")
  private volatile @Nullable ShapeTable newest;
  // Sonar S3077: volatile publishes the array, whose elements are atomic.
  @SuppressWarnings("java:S3077")
  private volatile @Nullable AtomicReferenceArray<ShapeTable> others;
  private @Nullable ShapeCredits credits;
  private final DocumentPageForms.Guess guess = new DocumentPageForms.Guess();
  private final @Nullable Supplier<Reader> readers;

  /** Tables that read their pages with the reader of whoever asks for them first, which has to live as long as they. */
  public ResourceShapes() {
    this.readers = null;
  }

  /**
   * Tables that outlive the transactions of a resource.
   *
   * @param readers opens a reader of the resource; it is closed after each page
   */
  public ResourceShapes(final Supplier<Reader> readers) {
    this.readers = requireNonNull(readers);
  }

  /** Reads the older segments of one table, whenever a shape of them is needed. */
  private record Pages(@Nullable Supplier<Reader> readers, @Nullable Reader reader, long head,
      ResourceConfiguration config) implements ShapeTable.PageSource {

    @Override
    public ShapeTablePage read(final PageReference reference) {
      if (reader != null) {
        return page(reference, reader, config);
      }
      try (final Reader own = requireNonNull(readers).get()) {
        return page(reference, own, config);
      }
    }

    @Override
    public SirixIOException unreadable(final RuntimeException cause) {
      return new SirixIOException("The shape table at " + head + " of resource " + config.getName()
          + " cannot be read: " + cause.getMessage(), UnreadablePage.named(config, head, cause));
    }
  }

  /**
   * The table of a revision.
   *
   * @param head the reference that the revision root has, {@code null} if it has none
   * @param reader reads the pages of the table when it is not in memory
   * @param config the resource
   * @throws SirixIOException if a page of the table cannot be read; the next call tries again
   */
  ShapeTable table(final @Nullable PageReference head, final Reader reader, final ResourceConfiguration config) {
    if (head == null) {
      return ShapeTable.EMPTY;
    }
    final ShapeTable kept = kept(head);
    return kept == null
        ? read(head, reader, config)
        : kept;
  }

  private @Nullable ShapeTable kept(final PageReference head) {
    final ShapeTable last = newest;
    if (last != null && last.isStoredAt(head)) {
      return last;
    }
    final AtomicReferenceArray<ShapeTable> tables = others;
    final ShapeTable other = tables == null
        ? null
        : tables.get(place(head));
    return other != null && other.isStoredAt(head)
        ? other
        : null;
  }

  private static int place(final PageReference head) {
    return (int) ((head.getKey() * 0x9E37_79B9_7F4A_7C15L) >>> (Long.SIZE - Integer.numberOfTrailingZeros(KEPT)));
  }

  /** Whether a table is in memory, so that {@link #table} reads nothing for it. */
  boolean has(final PageReference head) {
    return kept(head) != null;
  }

  private ShapeTable read(final PageReference head, final Reader reader, final ResourceConfiguration config) {
    return read(head, null, reader, config);
  }

  /**
   * As {@link #table} for a table that is not in memory.
   *
   * @param newestPage the page at {@code head} if it is read already
   */
  synchronized ShapeTable read(final PageReference head, final @Nullable ShapeTablePage newestPage, final Reader reader,
      final ResourceConfiguration config) {
    final ShapeTable kept = kept(head);
    if (kept != null) {
      return kept;
    }
    final ShapeTable last = newest;
    final Pages pages = new Pages(readers, readers == null
        ? reader
        : null, head.getKey(), config);
    final ShapeTable table;
    try {
      table = ShapeTable.of(last == null
          ? ShapeTable.EMPTY
          : last, newestPage == null
              ? page(head, reader, config)
              : newestPage,
          head, pages);
    } catch (final RuntimeException unreadable) {
      throw pages.unreadable(unreadable);
    }
    keep(head, table);
    if (last == null || table.size() > last.size()) {
      newest = table;
    }
    return table;
  }

  private static ShapeTablePage page(final PageReference reference, final Reader reader,
      final ResourceConfiguration config) {
    final Page page;
    try {
      page = reader.read(reference, config);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.named(config, reference.getKey(), failure);
    }
    if (page instanceof ShapeTablePage shapes) {
      return shapes;
    }
    throw UnreadablePage.failure(config, reference.getKey(),
        "The page at " + reference.getKey() + " is no page of a shape table", null);
  }

  private void keep(final PageReference head, final ShapeTable table) {
    AtomicReferenceArray<ShapeTable> tables = others;
    if (tables == null) {
      tables = new AtomicReferenceArray<>(KEPT);
      others = tables;
    }
    tables.set(place(head), table);
  }

  /**
   * Adds the shapes of a transaction to a table of this resource. It needs all shapes, so the table is loaded now if it is not.
   *
   * @param head where the table is stored, {@code null} for the empty one
   */
  synchronized ShapeAppender appender(final @Nullable PageReference head, final ShapeTable base) {
    ShapeTable complete = base;
    if (head != null && !base.isComplete()) {
      final ShapeTable kept = kept(head); // another writer may have loaded it
      complete = (kept == null
          ? base
          : kept).complete();
      keep(head, complete);
      final ShapeTable last = newest;
      if (last == null || last.isStoredAt(head)) {
        newest = complete;
      }
    }
    ShapeCredits accounts = credits;
    if (accounts == null) {
      accounts = new ShapeCredits();
      credits = accounts;
    }
    return new ShapeAppender(complete, accounts);
  }

  /** What the writers of this resource have learned about the form of its pages. It outlives a transaction. */
  DocumentPageForms.Guess guess() {
    return guess;
  }

  /** Take the table that a commit has written. */
  synchronized void publish(final PageReference head, final ShapeTable table) {
    keep(head, table);
    newest = table;
  }

  /** Drop all tables, because pages they were read from are cut off or were never made durable. */
  public synchronized void forget() {
    newest = null;
    others = null;
    credits = null;
  }
}
