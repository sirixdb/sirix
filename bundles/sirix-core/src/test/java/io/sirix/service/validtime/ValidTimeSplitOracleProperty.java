package io.sirix.service.validtime;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.api.NodeTrx;
import io.sirix.service.validtime.IntervalOracle.Step;
import io.sirix.service.validtime.RandomSplits.Call;
import io.sirix.service.validtime.ValidTimeSplitResult.AffectedRecord;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.jspecify.annotations.Nullable;

/**
 * Random records and repeated splits against {@link IntervalOracle}. The endpoints come from a
 * small pool, so that equal and touching endpoints are common.
 *
 * <p>
 * The interval part applies the plan to a list of ranges. The stored part runs the batch service
 * and asks after every call, at every endpoint and between them, what each record of the call
 * before says.
 */
@Verifies("VTP-201")
final class ValidTimeSplitOracleProperty {

  /** A record of the model list: a validity and what it says. */
  record Piece(@Nullable Instant from, @Nullable Instant to, String content) {
  }

  @Provide
  Arbitrary<List<Instant>> endpointPools() {
    final long first = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond();
    final long last = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond();
    final Arbitrary<Instant> anywhere = Arbitraries.longs().between(first, last).map(Instant::ofEpochSecond);
    final Arbitrary<Instant> close =
        Arbitraries.longs().between(-3, 3).map(micros -> Instant.EPOCH.plusNanos(micros * 1_000));
    return Arbitraries.oneOf(anywhere, close).list().ofMinSize(2).ofMaxSize(6);
  }

  private static @Nullable Instant pick(final List<Instant> pool, final Random random) {
    final int index = random.nextInt(pool.size() + 1);
    return index == pool.size()
        ? null
        : pool.get(index);
  }

  /** Two ends in order, either of them possibly open; an empty range opens at its end. */
  private static @Nullable Instant[] range(final List<Instant> pool, final Random random) {
    final Instant one = pick(pool, random);
    final Instant two = pick(pool, random);
    if (one == null || two == null) {
      return new Instant[] {one, two};
    }
    final int order = one.compareTo(two);
    return order == 0
        ? new Instant[] {one, null}
        : order < 0
            ? new Instant[] {one, two}
            : new Instant[] {two, one};
  }

  @Property(tries = 2_000)
  void repeatedSplitsSayWhatEachInstantSays(@ForAll("endpointPools") final List<Instant> pool,
      @ForAll final Random random, @ForAll @IntRange(min = 1, max = 5) final int calls) {
    final @Nullable Instant[] record = range(pool, random);
    final List<Step> steps = new ArrayList<>(calls);
    final List<@Nullable Instant> endpoints = new ArrayList<>();
    endpoints.add(record[0]);
    endpoints.add(record[1]);
    List<Piece> pieces = List.of(new Piece(record[0], record[1], "original"));
    final ValidTimeSplitPlanner.Plan plan = new ValidTimeSplitPlanner.Plan();
    for (int call = 0; call < calls; call++) {
      final @Nullable Instant[] portion = range(pool, random);
      final String content = random.nextInt(3) == 0
          ? null
          : "call " + call;
      steps.add(new Step(portion[0], portion[1], content));
      endpoints.add(portion[0]);
      endpoints.add(portion[1]);
      pieces = apply(pieces, steps.getLast(), plan);
    }
    for (final Instant t : IntervalOracle.probes(endpoints)) {
      final String expected = IntervalOracle.contentAt(record[0], record[1], "original", steps, t);
      final List<String> actual =
          pieces.stream().filter(piece -> IntervalOracle.covers(piece.from, piece.to, t)).map(Piece::content).toList();
      assertEquals(expected == null
          ? List.of()
          : List.of(expected), actual, () -> "at " + t + " after " + steps);
    }
  }

  private static List<Piece> apply(final List<Piece> records, final Step step, final ValidTimeSplitPlanner.Plan plan) {
    final List<Piece> result = new ArrayList<>(records.size() + 2);
    for (final Piece record : records) {
      final ValidTimeSplitPlannerTest.Pieces pieces =
          ValidTimeSplitPlannerTest.split(record.from, record.to, step.from(), step.to(), plan);
      if (pieces.overlap() == null) {
        result.add(record);
        continue;
      }
      if (pieces.leading() != null) {
        result.add(new Piece(pieces.leading().from(), pieces.leading().to(), record.content));
      }
      if (step.content() != null) {
        result.add(new Piece(pieces.overlap().from(), pieces.overlap().to(), step.content()));
      }
      if (pieces.trailing() != null) {
        result.add(new Piece(pieces.trailing().from(), pieces.trailing().to(), record.content));
      }
    }
    return result;
  }

  /**
   * Records of a stored resource; a second one gets the same calls with the node keys in another
   * order.
   */
  @Property(tries = 150)
  @Verifies("VTP-104")
  @Verifies("VTP-301")
  @Verifies("VTP-302")
  void storedRecordsSayWhatEachInstantSays(@ForAll final Random random,
      @ForAll @IntRange(min = 1, max = 6) final int count, @ForAll @IntRange(min = 1, max = 5) final int calls)
      throws IOException {
    final Path directory = Files.createTempDirectory("valid-time-split-oracle");
    final String json = RandomSplits.records(random, count);
    try {
      assertSplitsMeanWhatTheySay(new JsonStore(directory.resolve("one"), json),
          new JsonStore(directory.resolve("other"), json), random, calls);
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  @Property(tries = 200)
  @Verifies("VTP-104")
  @Verifies("VTP-204")
  @Verifies("VTP-301")
  @Verifies("VTP-302")
  void storedElementsSayWhatEachInstantSays(@ForAll final Random random,
      @ForAll @IntRange(min = 1, max = 6) final int count, @ForAll @IntRange(min = 1, max = 5) final int calls,
      @ForAll final boolean attributes) throws IOException {
    final Path directory = Files.createTempDirectory("valid-time-split-oracle");
    final String xml = RandomSplits.xmlRecords(random, count, attributes);
    try {
      assertSplitsMeanWhatTheySay(new XmlStore(directory.resolve("one"), xml, attributes),
          new XmlStore(directory.resolve("other"), xml, attributes), random, calls);
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  /** What the property needs of a stored resource, whatever its data model is. */
  private interface Store extends AutoCloseable {
    NodeTrx writer();

    List<StoredRow> rows();

    ValidTimeSplitResult run(Call call, long[] order);

    /** Every node with its key. */
    String nodes();

    @Override
    void close();
  }

  private record JsonStore(JsonRecords records) implements Store {
    JsonStore(final Path path, final String json) {
      this(new JsonRecords(path, json));
    }

    @Override
    public NodeTrx writer() {
      return records.wtx;
    }

    @Override
    public List<StoredRow> rows() {
      return StoredRow.readAll(records.wtx, 1);
    }

    @Override
    public ValidTimeSplitResult run(final Call call, final long[] order) {
      return call.run(records.wtx, order);
    }

    @Override
    public String nodes() {
      return StoredJson.readLoosely(records.wtx);
    }

    @Override
    public void close() {
      records.close();
    }
  }

  private record XmlStore(XmlRecords records) implements Store {
    XmlStore(final Path path, final String xml, final boolean attributes) {
      this(new XmlRecords(path, xml, builder -> attributes
          ? builder
          : builder.validTimePaths("validFrom", "validTo")));
    }

    @Override
    public NodeTrx writer() {
      return records.wtx;
    }

    @Override
    public List<StoredRow> rows() {
      return StoredRow.readAll(records.wtx);
    }

    @Override
    public ValidTimeSplitResult run(final Call call, final long[] order) {
      return call.run(records.wtx, order);
    }

    @Override
    public String nodes() {
      return StoredXml.nodes(records.wtx);
    }

    @Override
    public void close() {
      records.close();
    }
  }

  private static void assertSplitsMeanWhatTheySay(final Store store, final Store other, final Random random,
      final int calls) {
    try (store; other) {
      List<StoredRow> before = store.rows();
      for (int call = 0; call < calls; call++) {
        final Call next = RandomSplits.call(random, before, call);
        final long maxNodeKey = store.writer().getMaxNodeKey();
        final ValidTimeSplitResult result = store.run(next, next.nodeKeys());
        final List<StoredRow> after = store.rows();
        assertMeansTheSame(before, next, after, maxNodeKey);
        assertDescribes(result, before, after);

        final long[] ascending = next.nodeKeys().clone();
        Arrays.sort(ascending);
        assertEquals(result.toJson(), other.run(next, ascending).toJson());
        assertEquals(store.nodes(), other.nodes());
        store.writer().commit();
        other.writer().commit();
        before = after;
      }
    }
  }

  private static void assertMeansTheSame(final List<StoredRow> before, final Call call, final List<StoredRow> after,
      final long maxNodeKey) {
    final List<Instant> probes = new ArrayList<>();
    for (int month = 0; month <= 8; month++) {
      probes.add(RandomSplits.month(month).minusSeconds(86_400));
      probes.add(RandomSplits.month(month));
    }
    probes.add(RandomSplits.month(8).plusSeconds(1));
    int position = 0;
    final Set<Long> newKeys = new TreeSet<>();
    for (final StoredRow row : before) {
      final boolean isAffected =
          call.selects(row.nodeKey()) && probes.stream().anyMatch(t -> row.covers(t) && call.covers(t));
      // The pieces of a record are where it was, one after the other in the order of their validity.
      final List<StoredRow> pieces = new ArrayList<>();
      StoredRow previous = null;
      for (final Instant t : probes) {
        if (!row.covers(t)) {
          continue;
        }
        final boolean isInPortion = isAffected && call.covers(t);
        if (isInPortion && call.city() == null) {
          previous = null;
          continue;
        }
        final StoredRow piece =
            after.stream().filter(each -> each.covers(t) && sameRecord(each, row)).reduce((a, b) -> {
              throw new AssertionError(a + " and " + b + " both cover " + t);
            }).orElseThrow(() -> new AssertionError("nothing covers " + t + " of " + row + " after " + call));
        assertEquals(isInPortion
            ? row.withCity(requireNonNull(call.city()))
            : row.content(), piece.content());
        if (!isAffected || isInPortion) {
          assertEquals(row.nodeKey(), piece.nodeKey());
        } else {
          assertTrue(piece.nodeKey() > maxNodeKey);
        }
        if (!piece.equals(previous)) {
          pieces.add(piece);
        }
        previous = piece;
      }
      for (final StoredRow piece : pieces) {
        assertEquals(piece, after.get(position++));
        if (piece.nodeKey() > maxNodeKey) {
          assertTrue(newKeys.add(piece.nodeKey()));
        }
        assertTrue(!isAffected || piece.from() == null || piece.from().equals(row.from())
            || piece.from().equals(call.from()) || piece.from().equals(call.to()));
      }
    }
    assertEquals(after.size(), position, "nothing else is stored");
  }

  /** The id is the first member that is no bound, and different for each record of revision 1. */
  private static boolean sameRecord(final StoredRow one, final StoredRow other) {
    return one.content().split(",")[0].equals(other.content().split(",")[0]);
  }

  /** The result names the pieces by ascending original key, with the ranges that are stored. */
  private static void assertDescribes(final ValidTimeSplitResult result, final List<StoredRow> before,
      final List<StoredRow> after) {
    long previousRecord = 0;
    long previousNew = 0;
    for (final AffectedRecord record : result.getRecords()) {
      assertTrue(record.getNodeKey() > previousRecord);
      previousRecord = record.getNodeKey();
      final StoredRow original = row(before, record.getNodeKey());
      assertEquals(original.from(), record.getValidity().getStart());
      assertEquals(original.to(), record.getValidity().getEnd());
      for (final ValidTimeSplitResult.Piece piece : record.getPieces()) {
        final StoredRow stored = row(after, piece.getNodeKey());
        assertEquals(stored.from(), piece.getValidity().getStart());
        assertEquals(stored.to(), piece.getValidity().getEnd());
        if (piece.getNodeKey() != record.getNodeKey()) {
          assertTrue(piece.getNodeKey() > previousNew, "new keys follow the original keys, leading before trailing");
          previousNew = piece.getNodeKey();
        }
      }
    }
  }

  private static StoredRow row(final List<StoredRow> rows, final long nodeKey) {
    return rows.stream().filter(row -> row.nodeKey() == nodeKey).findFirst().orElseThrow();
  }
}
