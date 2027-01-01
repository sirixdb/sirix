package io.sirix.diff.algorithm.fmse;

import it.unimi.dsi.fastutil.ints.IntArrayList;

/** Hashes of texts and of the words in them. */
public final class WordHashes {

  /** More letters do not make a node more significant, and sums stay far from an overflow. */
  static final int MAX_LETTERS = 1024;

  /** A word with a letter says more than a number, which is often only the position in a list. */
  private static final int LETTER_WEIGHT = 4;

  /** Large, because a small factor gives short words like "Aa" and "BB" the same hash. */
  private static final int WORD_FACTOR = 0x9E3779B1;

  /** The first character that {@link Character#isIdeographic} knows; most texts are below it. */
  private static final char FIRST_IDEOGRAPH = '\u3006';

  private WordHashes() {}

  /**
   * Spreads the bits of a combined hash (the finalizer of SplitMix64).
   *
   * @param value the value
   * @return the spread value
   */
  public static long mix(final long value) {
    long mixed = value ^ 0x9E3779B97F4A7C15L;
    mixed = (mixed ^ (mixed >>> 30)) * 0xBF58476D1CE4E5B9L;
    mixed = (mixed ^ (mixed >>> 27)) * 0x94D049BB133111EBL;
    return mixed ^ (mixed >>> 31);
  }

  /**
   * @param text a text
   * @return its hash
   */
  public static long hash(final CharSequence text) {
    long hash = text.length();
    for (int i = 0; i < text.length(); i++) {
      hash = (hash ^ text.charAt(i)) * 0x9FB21C651E98DF25L;
    }
    return mix(hash);
  }

  /**
   * @param text a text
   * @return the number of its letters, up to {@link #MAX_LETTERS}
   */
  public static int letters(final CharSequence text) {
    int letters = 0;
    for (int i = 0; i < text.length() && letters < MAX_LETTERS; i++) {
      if (Character.isLetter(text.charAt(i))) {
        letters++;
      }
    }
    return letters;
  }

  /**
   * Splits a text into words, the longest runs of letters and digits. An ideograph is a word.
   *
   * @param text a text
   * @param words takes a hash of each word whose lowest bit says whether it has a letter
   */
  public static void words(final CharSequence text, final IntArrayList words) {
    int hash = 0;
    boolean open = false;
    boolean letter = false;
    for (int i = 0; i < text.length(); i++) {
      final char current = text.charAt(i);
      final boolean ideograph = current >= FIRST_IDEOGRAPH && Character.isIdeographic(current);
      if (open && (ideograph || !Character.isLetterOrDigit(current))) {
        words.add(word(hash, letter));
        open = false;
      }
      if (ideograph) {
        words.add(word(current, true));
      } else if (Character.isLetterOrDigit(current)) {
        hash = (open
            ? hash
            : 0) * WORD_FACTOR ^ current;
        letter = open && letter || Character.isLetter(current);
        open = true;
      }
    }
    if (open) {
      words.add(word(hash, letter));
    }
  }

  private static int word(final int hash, final boolean letter) {
    return (int) mix(hash) << 1 | (letter
        ? 1
        : 0);
  }

  /**
   * @param word an entry of {@link #words}
   * @return how much it says when two texts share it
   */
  static int weight(final int word) {
    return (word & 1) == 0
        ? 1
        : LETTER_WEIGHT;
  }
}
