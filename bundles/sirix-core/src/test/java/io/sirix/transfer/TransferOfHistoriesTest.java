package io.sirix.transfer;

import io.sirix.access.Databases;
import io.sirix.durability.Phrases;
import io.sirix.durability.StoredHistory;
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.exception.SirixUsageException;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;

import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.message;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-703 for everything a JSON store can hold but vectors: a history with an index of every kind,
 * symbol tables, dictionaries, temporal aggregates, valid time, reverts and truncations is exported
 * and imported, and every revision of the copy is compared with a model of what was written,
 * through the cursor and through every index.
 *
 * <p>
 * {@code -Dsirix.history.seed} takes another history.
 */
@Timeout(300)
final class TransferOfHistoriesTest {

  private static final long SEED = Long.getLong("sirix.history.seed", 1);
  private static final int STEPS = 9;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-703")
  @DisplayName("FMT-703: the copy of a history with every kind of page answers like the model of its source")
  void theCopyHoldsEveryRevision(final VersioningType versioning) {
    final Plan plan = new Plan(versioning, 3, SEED, 12, 3_000, true);
    final var source = new StoredHistory(plan, directory.resolve("source")).withoutVectors();
    Phrases.withDictionaries(true, () -> assertTransferred(versioning, source));
  }

  private void assertTransferred(final VersioningType versioning, final StoredHistory source) {
    try {
      source.create();
      for (int step = 0; step < STEPS; step++) {
        source.step();
      }
      assertTrue(source.valuePageUse().symbolTables() > 0 && source.valuePageUse().valueKeys() > 0,
          "test setup: the source has symbol tables and a dictionary of values");
      final int newest = source.newestRevision();
      final byte[] export = export(directory.resolve("source"));
      final Path place = directory.resolve("copy");
      load(export, place);
      Databases.clearGlobalCaches();

      final StoredHistory copy = source.continuedAt(place, newest);
      long compared = copy.everyRevision(place, newest, "the copy", false);
      assertArrayEquals(export, export(place));
      copy.step();
      copy.step();
      compared += copy.everyRevision(place, copy.newestRevision(), "the copy after more commits", false);
      compared += source.everyRevision(directory.resolve("source"), newest, "the source", false);
      System.out.printf("%s: seed %d, %d revisions, %d bytes exported, %d answers compared%n", versioning, SEED, newest,
          export.length, compared);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Embeddings come from the caller, so a copy without them would be a loss nobody hears of. */
  @Test
  @Verifies("FMT-702")
  void aHistoryWithVectorsIsRefusedByName() throws IOException {
    final Path place = directory.resolve("vectors");
    new StoredHistory(new Plan(VersioningType.FULL, 1, SEED, 3, 100), place).create();

    final var refusal = assertThrows(SirixUsageException.class, () -> export(place));

    assertEquals("Resource " + StoredHistory.RESOURCE + " has a vector index in revision 1, which the content does not "
        + "determine", message(refusal).trim());
  }
}
