package io.sirix.diff.algorithm.fmse;

import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** The words and hashes by which the import compares texts (JAPI-309, clause 3). */
@Verifies("JAPI-309")
final class WordHashesTest {

  private static List<Integer> words(final String text) {
    final IntArrayList words = new IntArrayList();
    WordHashes.words(text, words);
    return List.copyOf(words);
  }

  @Test
  void whatStandsBetweenWordsIsNoPartOfThem() {
    assertEquals(words("the court may"), words("  the,court -- (may)."));
    assertEquals(3, words("the court may").size());
    assertEquals(List.of(), words(" ,.; \n"));
    assertEquals(List.of(), words(""));
  }

  @Test
  void aWordIsTheSameInEveryTextAndEveryPlace() {
    final int court = words("court").getFirst();

    assertEquals(court, words("the court").get(1));
    assertEquals(court, words("court may").get(0));
    assertNotEquals(court, words("courts").getFirst());
    assertNotEquals(court, words("Court").getFirst());
    assertNotEquals(words("trap").getFirst(), words("part").getFirst());
  }

  @Test
  void shortWordsHaveHashesOfTheirOwn() {
    final Set<String> texts = new HashSet<>();
    final IntOpenHashSet hashes = new IntOpenHashSet();
    for (char first = '0'; first <= 'z'; first++) {
      for (char second = '0'; second <= 'z'; second++) {
        if (Character.isLetterOrDigit(first) && Character.isLetterOrDigit(second)) {
          texts.add("" + first + second);
          hashes.add((int) words("" + first + second).getFirst());
        }
      }
    }
    assertEquals(texts.size(), hashes.size());
  }

  @Test
  void anIdeographIsAWordAlsoBesideOtherLetters() {
    final List<Integer> words = words("第16条a法");

    assertEquals(5, words.size());
    assertEquals(words("第 16 条 a 法"), words);
    assertEquals(words("a 〆 切"), words("a〆切"));
    // Kana are letters and not ideographs; they stay together.
    assertEquals(1, words("ひらがな").size());
  }

  @Test
  void aWordWithALetterSaysMoreThanANumber() {
    assertEquals(1, WordHashes.weight(words("16").getFirst()));
    for (final String word : List.of("court", "16a", "a16", "条")) {
      assertEquals(4, WordHashes.weight(words(word).getFirst()), word);
    }
    // The letter of one word is no letter of the next one.
    assertEquals(1, WordHashes.weight(words("a 16").get(1)));
  }

  @Test
  void lettersAreCountedUpToALimit() {
    assertEquals(5, WordHashes.letters("16 (court) 2."));
    assertEquals(0, WordHashes.letters("16 2."));
    assertEquals(1024, WordHashes.letters("a".repeat(1024)));
    assertEquals(1024, WordHashes.letters("a".repeat(5000)));
  }

  @Test
  void textsWithTheSameLettersInAnotherOrderHaveOtherHashes() {
    final List<String> texts =
        List.of("", "a", "aa", "ab", "ba", "abc", "acb", "cab", "\u0000", "\u0000\u0000", "\u0100a");
    final LongOpenHashSet hashes = new LongOpenHashSet();
    texts.forEach(text -> hashes.add(WordHashes.hash(text)));

    assertEquals(texts.size(), hashes.size());
    assertEquals(WordHashes.hash("court"), WordHashes.hash(new StringBuilder("court")));
  }

  /**
   * The hashes are cut to their lower half, so each bit of a value has to reach each bit of its hash.
   */
  @Test
  void everyBitOfAValueChangesEveryBitOfItsHashInHalfOfTheCases() {
    final Random random = new Random(1);
    final int tries = 2_000;
    for (int input = 0; input < Long.SIZE; input++) {
      final int[] changed = new int[Long.SIZE];
      for (int i = 0; i < tries; i++) {
        final long value = random.nextLong();
        final long difference = WordHashes.mix(value) ^ WordHashes.mix(value ^ 1L << input);
        for (int output = 0; output < Long.SIZE; output++) {
          changed[output] += (int) (difference >>> output & 1);
        }
      }
      for (int output = 0; output < Long.SIZE; output++) {
        final double share = (double) changed[output] / tries;
        assertEquals(0.5, share, 0.1, "bit " + input + " to bit " + output);
      }
    }
  }

  /** Nothing of a value is lost, so two values never have the same hash. */
  @Test
  void differentValuesHaveDifferentHashes() {
    final Random random = new Random(2);
    final LongOpenHashSet values = new LongOpenHashSet();
    final LongOpenHashSet hashes = new LongOpenHashSet();
    for (int i = 0; i < 200_000; i++) {
      final long value = random.nextLong();
      values.add(value);
      hashes.add(WordHashes.mix(value));
    }
    assertEquals(values.size(), hashes.size());
  }

  @Test
  void theHashOfSmallNumbersAndSimilarTextsIsSpread() {
    final IntOpenHashSet halves = new IntOpenHashSet();
    for (long value = 0; value < 4096; value++) {
      halves.add((int) WordHashes.mix(value));
    }
    // Of 4,096 random numbers of 32 bits two are the same in one of 500 trials.
    assertEquals(4096, halves.size());
    final IntOpenHashSet texts = new IntOpenHashSet();
    for (char first = 'a'; first <= 'z'; first++) {
      for (char last = 'a'; last <= 'z'; last++) {
        texts.add((int) WordHashes.hash(first + " long text that ends with " + last));
      }
    }
    assertEquals(26 * 26, texts.size());
  }
}
