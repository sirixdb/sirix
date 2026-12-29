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

/**
 * The shape tables of a resource in memory (FMT-267). One table serves all transactions; those of older
 * revisions share its memory, unless the shapes had to move into larger arrays in between.
 *
 * <p>
 * A table is found by the place and the checksum of its newest page, which a revision root names. So
 * a table of a history that was cut off can never answer for another one, whenever it was read.
 * Nothing is read, and nothing but this object is allocated, before a transaction asks for a table.
 */
public final class ResourceShapes {

  /** The tables of so many revisions are kept besides the newest. */
  private static final int KEPT = 64;

  private volatile @Nullable ShapeTable newest;
  private volatile @Nullable AtomicReferenceArray<ShapeTable> others;
  private @Nullable ShapeCredits credits;
  private final DocumentPageForms.Guess guess = new DocumentPageForms.Guess();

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

  private synchronized ShapeTable read(final PageReference head, final Reader reader,
      final ResourceConfiguration config) {
    final ShapeTable kept = kept(head);
    if (kept != null) {
      return kept;
    }
    final ShapeTable last = newest;
    final ShapeTable table;
    try {
      table = ShapeTable.read(last == null
          ? ShapeTable.EMPTY
          : last, head, reference -> page(reference, reader, config));
    } catch (final RuntimeException unreadable) {
      throw new SirixIOException("The shape table at " + head.getKey() + " of resource " + config.getName()
          + " cannot be read: " + unreadable.getMessage(), unreadable);
    }
    keep(head, table);
    if (last == null || table.size() > last.size()) {
      newest = table;
    }
    return table;
  }

  private static ShapeTablePage page(final PageReference reference, final Reader reader,
      final ResourceConfiguration config) {
    final Page page = reader.read(reference, config);
    if (page instanceof ShapeTablePage shapes) {
      return shapes;
    }
    throw new SirixIOException("The page at " + reference.getKey() + " is no page of a shape table");
  }

  private void keep(final PageReference head, final ShapeTable table) {
    AtomicReferenceArray<ShapeTable> tables = others;
    if (tables == null) {
      tables = new AtomicReferenceArray<>(KEPT);
      others = tables;
    }
    tables.set(place(head), table);
  }

  /** Adds the shapes of a transaction to a table of this resource. */
  synchronized ShapeAppender appender(final ShapeTable base) {
    ShapeCredits accounts = credits;
    if (accounts == null) {
      accounts = new ShapeCredits();
      credits = accounts;
    }
    return new ShapeAppender(base, accounts);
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
