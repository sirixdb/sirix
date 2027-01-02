/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.page.ForcedForms;

import java.util.Locale;

/**
 * Which pages of a history have their records in rows ({@code -Dloss.rows}). Small documents do not pay for their
 * shapes, so the writers would leave nearly all of them slotted.
 */
public enum PageForms {
  /** The writers choose as they do for every store. */
  CHOSEN {
    @Override
    public ForcedForms force(final long seed) {
      return ForcedForms.counted();
    }
  },
  ROWS {
    @Override
    public ForcedForms force(final long seed) {
      return ForcedForms.rows();
    }
  },
  /** Rows in every second revision, so that fragments of both forms are combined. */
  TURNS {
    @Override
    public ForcedForms force(final long seed) {
      return ForcedForms.on((_, revision) -> (revision & 1) == 0);
    }
  },
  /** Each page of each revision by itself. */
  MIXED {
    @Override
    public ForcedForms force(final long seed) {
      return ForcedForms.on((pageKey, revision) -> mix(seed, pageKey, revision) < 0);
    }
  },
  SLOTTED {
    @Override
    public ForcedForms force(final long seed) {
      return ForcedForms.slotted();
    }
  };

  private static final String WANTED = System.getProperty("loss.rows", "chosen");

  /** The forms of a history: the one that is asked for, or with {@code drawn} one of the first four by the seed. */
  public static PageForms of(final long seed) {
    return WANTED.equals("drawn")
        ? values()[(int) Math.floorMod(mix(seed, 0, 0), 4L)]
        : valueOf(WANTED.toUpperCase(Locale.ROOT));
  }

  public abstract ForcedForms force(long seed);

  /** What the writers of this process stored and its readers turned back into slots. */
  public static String counts() {
    return "rowPages=" + ForcedForms.rowPages() + " slottedPages=" + ForcedForms.slottedPages() + " expanded="
        + ForcedForms.expandedPages();
  }

  private static long mix(final long seed, final long pageKey, final int revision) {
    long mixed = seed * 0x9E3779B97F4A7C15L + pageKey * 1_000_003L + revision;
    mixed = (mixed ^ mixed >>> 30) * 0xBF58476D1CE4E5B9L;
    mixed = (mixed ^ mixed >>> 27) * 0x94D049BB133111EBL;
    return mixed ^ mixed >>> 31;
  }
}
