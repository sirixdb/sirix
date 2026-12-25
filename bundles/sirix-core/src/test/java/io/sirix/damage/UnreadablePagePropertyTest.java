package io.sirix.damage;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-701 against a plain list of values: one bit of the length word of one overflow page is
 * flipped, then the values are asked for in any order. Each answer is the value of the list or the
 * error that names the damaged page, and only the one value on that page may fail.
 */
@Verifies(value = "FMT-701", kind = "property")
class UnreadablePagePropertyTest {

  private static final String RESOURCE = "damaged-resource";

  /** A value and whether it is long enough for an overflow page. */
  record Value(boolean onOverflowPage, int seed) {
    String text() {
      final SplittableRandom random = new SplittableRandom(seed);
      final StringBuilder text = new StringBuilder();
      while (text.length() < (onOverflowPage
          ? 2000 + seed % 1000
          : 5)) {
        text.append((char) ('a' + random.nextInt(26)));
      }
      return text.toString();
    }
  }

  @Provide
  Arbitrary<Value> value() {
    return Combinators.combine(Arbitraries.of(true, false), Arbitraries.integers().between(0, 1_000_000))
                      .as(Value::new);
  }

  @Property(tries = 60)
  void everyAnswerIsTheValueOrTheNamedPage(@ForAll @Size(min = 1, max = 8) final List<@From("value") Value> values,
      @ForAll @IntRange(max = 7) final int damagedPage, @ForAll @IntRange(max = 31) final int bit,
      @ForAll @Size(min = 1, max = 20) final List<@IntRange(max = 7) Integer> reads,
      @ForAll final boolean writeTransaction) throws IOException {
    final Path directory = Files.createTempDirectory("unreadable-page");
    try {
      final Path database = directory.resolve("damaged-database");
      final List<Long> keys = store(database, values);
      final Path data = StoredPageDamage.dataFile(database, RESOURCE);
      final List<Frame> pages = StoredPageDamage.frames(data, StoredPageDamage.OVERFLOW_PAGE);
      assertEquals(values.stream().filter(Value::onOverflowPage).count(), pages.size());
      final Frame damaged = pages.isEmpty()
          ? null
          : pages.get(damagedPage % pages.size());
      if (damaged != null) {
        StoredPageDamage.flipBit(data, damaged, bit);
      }
      try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
          JsonResourceSession session = db.beginResourceSession(RESOURCE);
          JsonNodeReadOnlyTrx trx = writeTransaction
              ? session.beginNodeTrx()
              : session.beginNodeReadOnlyTrx()) {
        int failing = -1;
        for (final int read : reads) {
          final int index = read % values.size();
          final long before = trx.getNodeKey();
          try {
            assertTrue(trx.moveTo(keys.get(index)), "the value exists");
            assertEquals(values.get(index).text(), trx.getValue());
          } catch (final RuntimeException failure) {
            final SirixCorruptionException refused = corruptionOf(failure);
            assertTrue(damaged != null && refused.getPageKey() == damaged.offset(), refused.getMessage());
            assertTrue(values.get(index).onOverflowPage(), "a short value lies on no overflow page");
            assertTrue(failing == -1 || failing == index, "one page holds one value");
            assertEquals(before, trx.getNodeKey(), "the position is kept");
            failing = index;
          }
        }
      }
    } finally {
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(directory);
    }
  }

  /** The named error itself or, where the reader keeps the type it had, the cause. */
  private static SirixCorruptionException corruptionOf(final RuntimeException failure) {
    for (Throwable current = failure; current != null; current = current.getCause()) {
      if (current instanceof final SirixCorruptionException corruption) {
        return corruption;
      }
    }
    throw failure;
  }

  private static List<Long> store(final Path database, final List<Value> values) {
    final List<Long> keys = new ArrayList<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (JsonResourceSession session = db.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO);
        final long array = wtx.getNodeKey();
        for (final Value value : values) {
          wtx.moveTo(array);
          wtx.insertStringValueAsLastChild(value.text());
          keys.add(wtx.getNodeKey());
        }
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    return keys;
  }
}
