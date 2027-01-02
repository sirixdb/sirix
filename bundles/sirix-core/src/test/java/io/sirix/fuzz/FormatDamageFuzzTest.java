package io.sirix.fuzz;

import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.fuzz.FormatDamageFuzz.Answer;
import io.sirix.fuzz.FormatDamageFuzz.Damage;
import io.sirix.fuzz.FormatDamageFuzz.Outcome;
import io.sirix.fuzz.FormatDamageFuzz.Region;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks the damage tool itself: a tool that reports nothing must mean that nothing happened. */
final class FormatDamageFuzzTest {

  @TempDir
  static Path directory;

  private static Path pristine;
  private static Map<String, Answer> expected;
  private static List<Region> regions;

  @BeforeAll
  static void build() throws Exception {
    pristine = directory.resolve("pristine");
    FormatDamageFuzz.build(pristine, VersioningType.SLIDING_SNAPSHOT);
    regions = FormatDamageFuzz.regions(pristine);
    final Path original = directory.resolve("original");
    FormatDamageFuzz.copy(pristine, original);
    expected = FormatDamageFuzz.askAll(original);
  }

  private static String outcomeOf(final Damage damage) throws IOException {
    final Path store = directory.resolve("damaged");
    FormatDamageFuzz.copy(pristine, store);
    if (damage != null) {
      FormatDamageFuzz.damage(store, damage);
    }
    return FormatDamageFuzz.compare(expected, FormatDamageFuzz.askAll(store)).split("\t", -1)[0];
  }

  @Test
  void everyReadAnswersOnTheUndamagedStoreAndAnswersTheSameAgain() throws IOException {
    expected.forEach(
        (probe, answer) -> assertEquals(Outcome.UNCHANGED, answer.outcome(), () -> probe + ": " + answer.detail()));
    assertEquals(Outcome.UNCHANGED.name(), outcomeOf(null));
  }

  @Test
  void aFlippedBitOfTheNewestRevisionRootIsRefusedByItsChecksum() throws IOException {
    final Region root = regions.stream()
                               .filter(region -> region.name().equals("image of kind 5"))
                               .reduce((_, last) -> last)
                               .orElseThrow();
    assertEquals(Outcome.REFUSED_CHECKSUM.name(), outcomeOf(new Damage(root, root.length() / 2, 4)));
  }

  @Test
  void theRegionsOfAFileDoNotOverlapAndStayInsideIt() throws IOException {
    final Map<String, List<Region>> byFile = new TreeMap<>();
    regions.forEach(region -> byFile.computeIfAbsent(region.file(), _ -> new ArrayList<>()).add(region));
    for (final Map.Entry<String, List<Region>> file : byFile.entrySet()) {
      int end = 0;
      for (final Region region : file.getValue()) {
        assertTrue(region.start() >= end, () -> "overlap at " + region);
        end = region.start() + region.length();
      }
      assertTrue(end <= Files.size(pristine.resolve(file.getKey())), file.getKey());
    }
  }

  @Test
  void aDrawIsRepeatableAndDamagesOneByteOrExchangesTwoRecords() throws IOException {
    final List<Damage> damages = FormatDamageFuzz.draw(regions, 2, 7);
    assertEquals(damages, FormatDamageFuzz.draw(regions, 2, 7));
    final Path store = directory.resolve("drawn");
    for (final Damage damage : damages) {
      assertTrue(damage.offset() < damage.region().length(), damage::toString);
      FormatDamageFuzz.copy(pristine, store);
      FormatDamageFuzz.damage(store, damage);
      final byte[] before = Files.readAllBytes(pristine.resolve(damage.region().file()));
      final byte[] after = Files.readAllBytes(store.resolve(damage.region().file()));
      final int at = damage.region().start() + damage.offset();
      if (damage.mask() == Damage.EXCHANGE_WITH_NEXT_RECORD) {
        assertArrayEquals(Arrays.copyOfRange(before, at, at + 32), Arrays.copyOfRange(after, at + 32, at + 64));
        assertArrayEquals(Arrays.copyOfRange(before, at + 32, at + 64), Arrays.copyOfRange(after, at, at + 32));
      } else {
        assertEquals(at, Arrays.mismatch(before, after));
        after[at] ^= (byte) damage.mask();
        assertArrayEquals(before, after);
      }
    }
  }

  @Test
  void aFailureIsClassifiedByItsInnermostCause() {
    assertEquals(Outcome.REFUSED_CHECKSUM,
        FormatDamageFuzz.classify(new IllegalStateException(new SirixCorruptionException(1, "page"))));
    assertEquals(Outcome.REFUSED, FormatDamageFuzz.classify(new SirixIOException("unknown flag")));
    assertEquals(Outcome.RAW_FAILURE,
        FormatDamageFuzz.classify(new SirixIOException(new IndexOutOfBoundsException("3"))));
    assertEquals(Outcome.OUT_OF_MEMORY,
        FormatDamageFuzz.classify(new IllegalStateException(new OutOfMemoryError("heap"))));
  }

  @Test
  void theMostHarmfulOutcomeOfAllReadsIsReported() {
    final Map<String, Answer> before =
        Map.of("a", new Answer(Outcome.UNCHANGED, 1, 0, ""), "b", new Answer(Outcome.UNCHANGED, 2, 0, ""));
    final Map<String, Answer> after =
        Map.of("a", new Answer(Outcome.UNCHANGED, 9, 0, ""), "b", new Answer(Outcome.REFUSED, 0, 0, "no"));
    assertNotNull(FormatDamageFuzz.compare(before, after));
    assertTrue(FormatDamageFuzz.compare(before, after).startsWith("WRONG_ANSWER\ta\t"));
    assertTrue(FormatDamageFuzz.compare(before, before).startsWith("UNCHANGED\t"));
  }
}
