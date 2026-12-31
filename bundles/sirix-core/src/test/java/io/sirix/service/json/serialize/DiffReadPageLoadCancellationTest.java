package io.sirix.service.json.serialize;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-310: after the connection closed, a computed diff performs at most 4,096 further page loads,
 * a record read counting as 16 of them. The close falls into the walk over the page evidence and
 * into the comparison that follows it.
 */
final class DiffReadPageLoadCancellationTest extends CoreDiffReadFixture {
  private static final long BOUND = 4096;
  private static final int PAGES_PER_RECORD = 16;
  private static final int WIDTH = 100_000;
  private static final int STRIDE = 512;

  private static final class Loads implements DiffReadWork.Observer {
    private long pages;
    private long records;

    // Without @Override this class also compiles, and then fails, before the event exists (CONV-308).
    @SuppressWarnings("java:S1161")
    public void pageLoads(final int count) {
      pages += count;
    }

    @Override
    public void recordRead(final long key, final DiffReadWork.Purpose purpose, final int revision) {
      records++;
    }

    long total() {
      return pages + PAGES_PER_RECORD * records;
    }
  }

  /** An update on every second leaf of the document index, at least. */
  private void scattered() {
    final String numbers =
        IntStream.range(0, WIDTH).mapToObj(Integer::toString).collect(Collectors.joining(",", "[", "]"));
    history("scattered", HashType.NONE, true, numbers, writer -> {
      final long first = at(writer, 0);
      for (int index = 0; index < WIDTH; index += STRIDE) {
        assertTrue(writer.moveTo(first + index));
        writer.setNumberValue(-1 - index);
      }
      writer.commit();
    });
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 1_000, 6_000, 50_000, 1_000_000})
  void aClosedRequestPerformsAtMostTheBoundOfFurtherPageLoads(final long flip) {
    scattered();
    final Loads whole = new Loads();
    run(whole, Long.MAX_VALUE);
    assertTrue(whole.total() > flip + 2 * BOUND, "control: the whole diff loads far more pages: " + whole.total());

    final Loads closed = new Loads();
    assertThrows(DiffReadCancelledException.class, () -> run(closed, flip));
    assertTrue(closed.total() >= flip, "control: the close happened");
    // The close is seen by the first load at or above the flip.
    final long after = closed.total() - flip;
    assertTrue(after <= BOUND, "page loads after the close: " + after);
  }

  /** The walk itself is counted: it reaches every changed leaf of both revisions. */
  @Test
  void theEvidenceWalkCountsTheLeavesOfBothRevisions() {
    scattered();
    final Loads whole = new Loads();
    run(whole, Long.MAX_VALUE);
    // The document node, the array and its numbers: every leaf holds an updated number, the last too.
    final long leaves = (WIDTH + 2 + 1023) / 1024;
    final long leafLoads = 2 * PAGES_PER_RECORD * leaves;
    assertTrue(whole.pages >= leafLoads + 2, "both revisions also load the index above the leaves: " + whole.pages);
    assertEquals(0, whole.pages % 2, "both revisions are loaded in step");
  }

  private void run(final Loads loads, final long flip) {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("scattered");
        var before = session.beginNodeReadOnlyTrx(1);
        var after = session.beginNodeReadOnlyTrx(2)) {
      new DiffReadSerializer(before, after, "db", "scattered", 0, false, -1, false, -1, false, Long.MAX_VALUE, 5000, 8,
          false, new ByteArrayOutputStream(), new DiffReadWork(() -> loads.total() >= flip, loads)).serialize();
    }
  }
}
