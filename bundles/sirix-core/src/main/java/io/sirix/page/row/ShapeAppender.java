/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Adds the shapes of one transaction to a shape table (FMT-267). Until the transaction commits nobody
 * else sees them; one that is not committed is dropped with its appender.
 *
 * <p>
 * Threads that encode pages in parallel share an appender. Looking up shapes takes no lock. Adding
 * them does, which happens once for each new shape of a resource.
 */
public final class ShapeAppender {

  /** An older segment with fewer bytes may be taken over by a new page. */
  static final int SMALL_SEGMENT_BYTES = 1 << 16;

  private final ShapeTable base;
  /** Has at least {@link #visible} shapes, as it is written before that field and read behind it. */
  // Sonar S3077: shapes are added under the lock and are seen by who reads the number of visible shapes,
  // which is written behind them.
  @SuppressWarnings("java:S3077")
  private volatile ShapeStore store;
  private volatile int visible;

  private final ShapeCredits credits;

  /** Add to {@code base}. */
  public ShapeAppender(final ShapeTable base) {
    this(base, new ShapeCredits());
  }

  /** Add to {@code base}, with the accounts that earlier transactions of the resource left. */
  public ShapeAppender(final ShapeTable base, final ShapeCredits credits) {
    this(base, base.size(), credits);
  }

  /** Add behind the first shapes of {@code base}. */
  ShapeAppender(final ShapeTable base, final int shapes) {
    this(base, shapes, new ShapeCredits());
  }

  private ShapeAppender(final ShapeTable base, final int shapes, final ShapeCredits credits) {
    this.base = base;
    this.credits = credits;
    this.store = base.store();
    this.visible = shapes;
  }

  ShapeStore store() {
    return store;
  }

  /** Whether the transaction has added a shape. */
  public boolean hasNewShapes() {
    return visible > base.size();
  }

  /** The table with every shape added so far, for reads inside the transaction. */
  public synchronized ShapeTable table() {
    return hasNewShapes()
        ? new ShapeTable(store, visible, base.segments())
        : base;
  }

  /** The number of a shape that another appender has, or -1 if this one does not have it. */
  int numberOf(final ShapeAppender other, final int shape) {
    final int known = visible;
    final ShapeStore theirs = other.store;
    final long found = theirs.directory[shape];
    return store.find(theirs.entries, ShapeStore.firstLongOf(found), ShapeStore.sizeOf(found), theirs.hashes[shape],
        known);
  }

  /** Look up the shapes of a page. Those that the table does not have get {@link ShapeBatch#NEW}. */
  void find(final ShapeBatch batch) {
    final int known = visible;
    final ShapeStore current = store;
    for (int shape = 0; shape < batch.size; shape++) {
      batch.numbers[shape] = find(current, batch, shape, known);
    }
  }

  private static int find(final ShapeStore current, final ShapeBatch batch, final int shape, final int known) {
    return current.find(batch.entries, batch.firstRecord[shape] * ShapeEntry.LONGS, batch.sizes[shape],
        batch.hashes[shape], known);
  }

  /** Whether the table has a shape, or an account is kept for it. */
  boolean isKnown(final ShapeBatch batch, final int shape) {
    return find(store, batch, shape, visible) >= 0 || credits.has(batch.hashes[shape]);
  }

  /** Keep an account for each shape that is not known, so that it is when it comes again. */
  void remember(final ShapeBatch batch) {
    for (int shape = 0; shape < batch.size; shape++) {
      if (!isKnown(batch, shape)) {
        credits.add(batch.hashes[shape], 1);
      }
    }
  }

  /**
   * Whether a page pays for its new shapes, together with the pages that were declined because of them
   * before. If not, what it would have saved is put on the accounts of these shapes.
   *
   * @param saved the bytes that the page may spend on shapes; below 0 it is not even small enough without
   */
  boolean isWorth(final ShapeBatch batch, final long saved, final RowBytes scratch) {
    final long missing = missing(batch, scratch);
    if (missing <= saved) {
      return true;
    }
    if (saved > 0) {
      for (int shape = 0; shape < batch.size; shape++) {
        if (batch.numbers[shape] == ShapeBatch.NEW) {
          credits.add(batch.hashes[shape], (int) Math.ceilDiv(saved * batch.missing[shape], missing));
        }
      }
    }
    return false;
  }

  /** What the shapes of a page that the table does not have still count for. It looks and changes nothing. */
  long missing(final ShapeBatch batch, final RowBytes scratch) {
    find(batch);
    long missing = 0;
    for (int shape = 0; shape < batch.size; shape++) {
      if (batch.numbers[shape] == ShapeBatch.NEW) {
        scratch.size = 0;
        scratch.reserve(ShapeCodec.maxBytes(batch.sizes[shape]));
        final int bytes = ShapeCodec.write(batch.entries, batch.firstRecord[shape] * ShapeEntry.LONGS,
            batch.sizes[shape], scratch.bytes, 0);
        batch.missing[shape] = credits.missing(batch.hashes[shape], bytes);
        missing += batch.missing[shape];
      }
    }
    return missing;
  }

  /**
   * Give a number to every shape of a page that has none.
   *
   * @return {@code false} if the table has no room for all of them; it is unchanged then
   */
  synchronized boolean addNew(final ShapeBatch batch) {
    int newShapes = 0;
    int newRecords = 0;
    for (int shape = 0; shape < batch.size; shape++) {
      // Another thread may have added the shape since the page was looked up.
      if (batch.numbers[shape] == ShapeBatch.NEW) {
        batch.numbers[shape] = find(store, batch, shape, visible);
        if (batch.numbers[shape] == ShapeBatch.NEW) {
          newShapes++;
          newRecords += ShapeExtension.units(batch.sizes[shape]);
        }
      }
    }
    if (newShapes == 0) {
      return true;
    }
    final ShapeStore current = store;
    synchronized (current) {
      final ShapeStore target = withRoom(current, newShapes, newRecords);
      if (target == null) {
        return false;
      }
      for (int shape = 0; shape < batch.size; shape++) {
        if (batch.numbers[shape] == ShapeBatch.NEW) {
          batch.numbers[shape] = target.shapes;
          target.append(batch.entries, batch.firstRecord[shape] * ShapeEntry.LONGS, batch.sizes[shape],
              batch.hashes[shape]);
        }
      }
      publish(target);
    }
    return true;
  }

  /**
   * Add one shape.
   *
   * @param size as {@link ShapeExtension#size} gives it
   * @return {@code false} if the table has an equal one, or no room for it; it is unchanged then
   */
  synchronized boolean append(final long[] entries, final int size) {
    final int units = ShapeExtension.units(size);
    final long hash = ShapeCodec.hash(entries, 0, units);
    final ShapeStore current = store;
    if (current.find(entries, 0, size, hash, visible) >= 0) {
      return false;
    }
    synchronized (current) {
      final ShapeStore target = withRoom(current, 1, units);
      if (target == null) {
        return false;
      }
      target.append(entries, 0, size, hash);
      publish(target);
    }
    return true;
  }

  private void publish(final ShapeStore target) {
    store = target;
    visible = target.shapes;
  }

  /**
   * The store, whose monitor the caller holds, or a copy when it is too small or somebody else has
   * added to it. {@code null} when the shapes would pass a limit of the table.
   */
  private @Nullable ShapeStore withRoom(final ShapeStore current, final int newShapes, final int newRecords) {
    final int kept = visible;
    final int records = newRecords + (kept == 0
        ? 0
        : ShapeStore.endOf(current.directory[kept - 1]));
    if (kept + newShapes > ShapeTable.MAX_SHAPES || records > ShapeTable.MAX_RECORDS) {
      return null;
    }
    // Every resource starts with the same empty table, which therefore nobody may add to.
    final boolean own = current.shapes == kept && current != ShapeTable.EMPTY.store();
    return own && current.hasRoomFor(newShapes, newRecords)
        ? current
        : current.copy(kept, kept + newShapes, records);
  }

  /**
   * The page that stores the new shapes (FMT-266). It takes over older segments that are not larger
   * than what it has, so that a table is always in few pages and a shape is written seldom.
   */
  public synchronized ShapeTablePage page() {
    if (!hasNewShapes()) {
      throw new IllegalStateException("The transaction has added no shape");
    }
    final ShapeSegments old = base.segments();
    byte[] added = new byte[maxBytes(base.size(), visible)];
    added = Arrays.copyOf(added, write(base.size(), visible, added, 0));
    int first = base.size();
    int older = old.count();
    int taken = 0;
    while (older > 0 && old.bytes()[older - 1] < SMALL_SEGMENT_BYTES
        && old.bytes()[older - 1] <= added.length + taken) {
      older--;
      taken += old.bytes()[older];
      first -= old.shapes()[older];
    }
    final byte[] own = new byte[taken + added.length];
    // Encoding a shape gives the bytes that it was read from, so the older ones take what they took.
    final int rewritten = write(first, base.size(), own, 0);
    if (rewritten != taken) {
      throw new IllegalStateException("Shapes of " + taken + " bytes take " + rewritten + " when written again");
    }
    System.arraycopy(added, 0, own, taken, added.length);

    final List<PageReference> references = new ArrayList<>(older);
    final int[] olderShapes = new int[older];
    final int[] olderBytes = new int[older];
    for (int segment = 0; segment < older; segment++) {
      final PageReference reference = new PageReference();
      reference.setKey(old.keys()[segment]);
      reference.setHash(old.hashes()[segment]);
      references.add(reference);
      olderShapes[segment] = old.shapes()[segment];
      olderBytes[segment] = old.bytes()[segment];
    }
    return new ShapeTablePage(references, olderShapes, olderBytes, visible - first, own);
  }

  private int maxBytes(final int from, final int to) {
    long bytes = 0;
    for (int shape = from; shape < to; shape++) {
      bytes += ShapeCodec.maxBytes(ShapeStore.sizeOf(store.directory[shape]));
    }
    return Math.toIntExact(bytes);
  }

  private int write(final int from, final int to, final byte[] target, final int offset) {
    int at = offset;
    for (int shape = from; shape < to; shape++) {
      final long found = store.directory[shape];
      at = ShapeCodec.write(store.entries, ShapeStore.firstLongOf(found), ShapeStore.sizeOf(found), target, at);
    }
    return at;
  }

  /**
   * The table of the revision, once its page has been written.
   *
   * @param page what {@link #page} gave
   * @param head where it was stored
   */
  public synchronized ShapeTable storedTable(final ShapeTablePage page, final PageReference head) {
    return new ShapeTable(store, visible, ShapeSegments.of(page, head));
  }
}
