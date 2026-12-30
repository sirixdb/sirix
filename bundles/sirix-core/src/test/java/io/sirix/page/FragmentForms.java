/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import java.util.EnumSet;
import java.util.Set;

/** The forms that the document pages of a store of a test get, so that its chains have fragments of them. */
public enum FragmentForms {
  SLOTTED(PageKind.KEYVALUELEAFPAGE), ROWS(PageKind.ROW_PAGE),
  /** Slotted pages of revision 1 below rows of the later ones. */
  ROWS_ON_SLOTS(PageKind.KEYVALUELEAFPAGE, PageKind.ROW_PAGE),
  /** Slotted pages up to revision 4, which is a whole one under DIFFERENTIAL with a window of 4, below rows. */
  ROWS_ON_LATER_SLOTS(PageKind.KEYVALUELEAFPAGE, PageKind.ROW_PAGE),
  /** Rows of the empty resource and of revision 1 below slotted pages. */
  SLOTS_ON_ROWS(PageKind.KEYVALUELEAFPAGE, PageKind.ROW_PAGE),
  /** Rows in every second revision. */
  BY_TURNS(PageKind.KEYVALUELEAFPAGE, PageKind.ROW_PAGE);

  private final Set<PageKind> kinds;

  FragmentForms(final PageKind first, final PageKind... others) {
    kinds = EnumSet.of(first, others);
  }

  /** The page kinds that document pages have then. */
  public Set<PageKind> kinds() {
    return EnumSet.copyOf(kinds);
  }

  /** Have the writers of this process take these forms. */
  public ForcedForms force() {
    return ForcedForms.on((_, revision) -> switch (this) {
      case SLOTTED -> false;
      case ROWS -> true;
      case ROWS_ON_SLOTS -> revision > 1;
      case ROWS_ON_LATER_SLOTS -> revision > 4;
      case SLOTS_ON_ROWS -> revision <= 1;
      case BY_TURNS -> (revision & 1) == 0;
    });
  }
}
