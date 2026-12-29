/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesOut;
import io.sirix.page.row.ShapeAppender;
import org.jspecify.annotations.Nullable;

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
        final boolean both) {}

    /** Change the image of a row page that starts at {@code start}. */
    default void change(final KeyValueLeafPage page, final BytesOut<?> image, final long start,
        final ShapeAppender shapes) {}
  }

  static volatile @Nullable Rule ruleOfTests;

  private final Supplier<ShapeAppender> shapes;
  private final Guess guess;

  /**
   * @param shapes the appender of the transaction. It is asked for when a page needs it and not before
   * @param guess what the writers of the resource have learned
   */
  public DocumentPageForms(final Supplier<ShapeAppender> shapes, final Guess guess) {
    this.shapes = requireNonNull(shapes);
    this.guess = requireNonNull(guess);
  }

  ShapeAppender shapes() {
    return shapes.get();
  }

  Guess guess() {
    return guess;
  }
}
