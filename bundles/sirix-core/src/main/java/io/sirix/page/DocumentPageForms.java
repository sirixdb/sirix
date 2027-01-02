/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesOut;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.SpilledShapes;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * What the encoder of record pages needs to give the document pages of one writer their form (FMT-265): the
 * shapes of the resource, and a guess which form is made first. A page that has none keeps the slotted form.
 */
public final class DocumentPageForms {

  /**
   * Which form is made first, for pages of about the same number of records. It saves work when it is right
   * and never changes what a page becomes. All writers of a resource share one, without any order between them.
   */
  public static final class Guess {
    /** A bit for each power of two of records: the last such page kept the slotted form. */
    private int slottedFirst;

    boolean rowsFirst(final int records) {
      return (slottedFirst >>> sizeClass(records) & 1) == 0;
    }

    void learn(final int records, final boolean rows) {
      if (rowsFirst(records) != rows) {
        slottedFirst ^= 1 << sizeClass(records);
      }
    }

    private static int sizeClass(final int records) {
      return Integer.SIZE - Integer.numberOfLeadingZeros(records);
    }
  }

  /** What a test puts in the place of the rule. No property and no public method reaches it. */
  interface Rule {
    /** Above 0: the row form, if the page has one. Below 0: the slotted form. 0: what FMT-265 says. */
    int form(long pageKey, int revision);

    /**
     * The writer has stored the page.
     *
     * @param declined why it keeps the slotted form, if it was asked
     * @param both whether the page was encoded in both forms to know it
     */
    default void stored(final KeyValueLeafPage page, final boolean rows, final @Nullable String declined,
        final boolean both) {
      // Most rules only choose.
    }

    /** Change the image of a row page that starts at {@code start}. */
    default void change(final KeyValueLeafPage page, final BytesOut<?> image, final long start,
        final ShapeAppender shapes) {
      // Most rules leave the image as it is.
    }
  }

  // Sonar S3077: volatile publishes the rule of a test, which has no state that changes unsynchronized.
  @SuppressWarnings("java:S3077")
  static volatile @Nullable Rule ruleOfTests;

  private final Supplier<ShapeAppender> shapes;
  private final Guess guess;
  /** For the pages that a storage epoch spills, {@code null} for those that go into the data file. */
  private final @Nullable SpilledShapes spilled;
  /** Whether a spilled page had more shapes than fit into one table. */
  private volatile boolean refused;

  /**
   * @param shapes the appender of the transaction. It is asked for when a page needs it and not before
   * @param guess what the writers of the resource have learned
   */
  public DocumentPageForms(final Supplier<ShapeAppender> shapes, final Guess guess) {
    this.shapes = requireNonNull(shapes);
    this.guess = requireNonNull(guess);
    this.spilled = null;
  }

  private DocumentPageForms(final SpilledShapes spilled, final Guess guess) {
    this.shapes = spilled::appender;
    this.guess = guess;
    this.spilled = spilled;
  }

  /**
   * For the pages that this writer spills. They get the row form whatever their shapes cost, and add nothing to the
   * table. {@link #store} settles both when the commit copies them.
   *
   * @param table what the shape table of the transaction has now
   */
  public DocumentPageForms ofSpilledPages(final ShapeTable table) {
    return new DocumentPageForms(new SpilledShapes(table), guess);
  }

  /** The shapes of the spilled pages, to read these. */
  public ShapeTable spilledTable() {
    return requireNonNull(spilled).appender().table();
  }

  /**
   * Whether a page that was spilled in the slotted form may have the row form, because the spilled pages had too many
   * shapes. The page has to be asked again then.
   */
  public boolean hasRefusedPages() {
    return refused;
  }

  /**
   * Make a row page that was spilled ready for the data file.
   *
   * @param image the image as it was spilled, which is changed
   * @param table the shapes of the data file
   * @return {@code false} if the table does not have all shapes of the page. The page has to be asked again then
   */
  public boolean store(final MemorySegment image, final ShapeAppender table) {
    return RowPageImage.renumber(image, requireNonNull(spilled), table);
  }

  boolean isForSpilledPages() {
    return spilled != null;
  }

  void refusePages() {
    refused = true;
  }

  ShapeAppender shapes() {
    return shapes.get();
  }

  Guess guess() {
    return guess;
  }
}
