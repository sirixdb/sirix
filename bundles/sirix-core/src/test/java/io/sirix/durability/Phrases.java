/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.durability;

import io.sirix.api.StorageEngineReader;
import io.sirix.page.ValuePage;

import java.util.SplittableRandom;

/**
 * Texts that a symbol table compresses well, in vocabularies that follow one another: a table made
 * from the words of one era saves nothing on those of the next, so a history goes through several
 * tables.
 */
public final class Phrases {

  /** How many phrases a record has. Eight records give enough of them for a table. */
  static final int PER_RECORD = 12;

  /**
   * The property that decides which text columns of a projection get a dictionary of whole values.
   */
  private static final String DICTIONARIES = "sirix.projection.globalDict";

  private static final int WORDS = 40;

  private Phrases() {}

  /** What a store holds below its value page at the newest revision, to prove that it uses it. */
  public record Use(long symbolTables, long valueKeys) {
    static Use of(final StorageEngineReader reader) {
      final ValuePage page = reader.getValuePage(reader.getActualRevisionRootPage());
      return page == null
          ? new Use(0, 0)
          : new Use(page.getLargestKey(ValuePage.SYMBOL_TABLES), page.getLargestKey(ValuePage.PROJECTION_VALUES));
    }
  }

  /** Eight words of the vocabulary of an era, 50 to 80 characters. */
  public static String of(final SplittableRandom random, final int era) {
    final StringBuilder text = new StringBuilder(80);
    for (int word = 0; word < 8; word++) {
      if (word > 0) {
        text.append(' ');
      }
      // The letters of a word depend on the era alone, so two eras have hardly a pair of letters in
      // common.
      long state = (era * 1_000L + random.nextInt(WORDS)) * 0x9E3779B97F4A7C15L + 0x632BE59BD9B4E019L;
      for (int letter = 0; letter < 7; letter++) {
        state = (state ^ state >>> 29) * 0xBF58476D1CE4E5B9L;
        text.append((char) ((era % 2 == 0
            ? 'a'
            : 'A') + (state >>> 40) % 26));
      }
    }
    return text.toString();
  }

  /**
   * Runs {@code work} while every text column of a new projection gets a dictionary of whole values.
   */
  public static void withDictionaries(final boolean dictionaries, final Runnable work) {
    final String before = System.getProperty(DICTIONARIES);
    System.setProperty(DICTIONARIES, dictionaries
        ? "always"
        : "never");
    try {
      work.run();
    } finally {
      if (before == null) {
        System.clearProperty(DICTIONARIES);
      } else {
        System.setProperty(DICTIONARIES, before);
      }
    }
  }
}
