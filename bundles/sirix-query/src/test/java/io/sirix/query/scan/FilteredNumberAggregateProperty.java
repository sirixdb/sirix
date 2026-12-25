/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static io.sirix.query.scan.FilteredNumberAggregates.FUNCTIONS;
import static io.sirix.query.scan.FilteredNumberAggregates.cold;
import static io.sirix.query.scan.FilteredNumberAggregates.coldCount;
import static io.sirix.query.scan.FilteredNumberAggregates.query;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.query.scan.FilteredNumberAggregates.Run;
import io.sirix.query.scan.QryFixture.Outcome;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.RandomDistribution;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.constraints.IntRange;

/**
 * QRY-903 on random documents: the column route, the record route and the interpreter give the same
 * aggregate, whatever the values' width, the bounds, the gaps, the fractions, the updates and
 * deletes of later revisions, the versioning type and the number of threads.
 *
 * <p>
 * A document is drawn from one seed, so a failing try repeats from the seed the message names.
 */
@Verifies("QRY-903")
final class FilteredNumberAggregateProperty {

  private static final String RESOURCE = "r";
  private static final String[] LOWER = {"ge", "gt"};
  private static final String[] UPPER = {"le", "lt"};

  /** Records of three nodes each that reach past the second page of 1,024 nodes. */
  private static final int MORE_THAN_TWO_PAGES = 700;

  @Provide
  Arbitrary<VersioningType> versionings() {
    return Arbitraries.of(VersioningType.class);
  }

  /** Uniform: the library favours small numbers, and a document of one page has no page to merge. */
  @Provide
  Arbitrary<Integer> recordCounts() {
    return Arbitraries.integers().between(1, 1_800).withDistribution(RandomDistribution.uniform());
  }

  /**
   * Values spread over {@code width} bits above a base that may lie at either end of the long range.
   */
  private record Domain(long base, int width) {

    long draw(final Random random) {
      return width == 64
          ? random.nextLong()
          : base + (random.nextLong() >>> 1 & (1L << width) - 1L);
    }

    static Domain of(final Random random, final int width) {
      final long base = switch (random.nextInt(4)) {
        case 0 -> 0L;
        case 1 -> Long.MIN_VALUE;
        case 2 -> Long.MAX_VALUE - ((1L << Math.min(width, 62)) - 1L);
        default -> random.nextInt(2_000_000) - 1_000_000L;
      };
      return new Domain(base, width);
    }
  }

  private static String value(final Random random, final Domain domain, final int fractionOneIn) {
    final long value = domain.draw(random);
    return fractionOneIn > 0 && random.nextInt(fractionOneIn) == 0
        ? value + ".5"
        : Long.toString(value);
  }

  /** A bound on or beside a drawn value, or an end of the long range. */
  private static long bound(final Random random, final Domain domain) {
    return switch (random.nextInt(8)) {
      case 0 -> Long.MIN_VALUE + random.nextInt(2);
      case 1 -> Long.MAX_VALUE - random.nextInt(2);
      default -> domain.draw(random) + random.nextInt(3) - 1L;
    };
  }

  @Property(tries = 40, shrinking = ShrinkingMode.OFF)
  void everyRouteGivesTheSameAggregate(@ForAll final long seed, @ForAll("recordCounts") final int records,
      @ForAll @IntRange(min = 1, max = 64) final int bits, @ForAll("versionings") final VersioningType versioning)
      throws Exception {
    final Random random = new Random(seed);
    final Domain domain = Domain.of(random, bits == 63
        ? 64
        : bits);
    final int fractionOneIn = random.nextInt(3) == 0
        ? 700
        : 0;
    final String what = "seed=" + seed + " records=" + records + " bits=" + bits + " " + versioning + " " + domain;
    final Path dir = Files.createTempDirectory("sirix-filtered-aggregate-");
    final QryFixture fixture = new QryFixture(dir, "db", versioning, null, true);
    try {
      final StringBuilder json = new StringBuilder("[");
      for (int i = 0; i < records; i++) {
        json.append(i == 0
            ? ""
            : ",").append("{\"id\":").append(i);
        if (i % 50 == 0 || random.nextInt(9) != 0) {
          json.append(",\"x\":").append(value(random, domain, fractionOneIn));
        }
        json.append('}');
      }
      fixture.store(RESOURCE, json.append(']').toString());
      final String all = "for $r in " + fixture.src(RESOURCE) + " where ";
      // Revision 2 changes a value on every page, so a store with fragments holds each page in two.
      fixture.update(
          all + "$r.id mod 50 = 0 return replace json value of $r.x with " + value(random, domain, fractionOneIn));
      for (int edit = random.nextInt(3); edit > 0; edit--) {
        final int from = random.nextInt(records);
        final String some = all + "$r.id ge " + from + " and $r.id lt " + (from + 1 + random.nextInt(400));
        fixture.update(random.nextBoolean()
            ? some + " return delete json $r.x"
            : some + " and exists($r.x) return replace json value of $r.x with "
                + value(random, domain, fractionOneIn));
      }
      final long merged = assertRoutesAgree(fixture, 2, bound(random, domain), bound(random, domain), random, what);
      // Agreement alone would also hold if every page fell back. Opening the document merges its
      // first page, so only a later one can show the merge. A fraction or the smallest long sends its
      // page back to the records.
      if (versioning != VersioningType.FULL && records >= MORE_THAN_TWO_PAGES && fractionOneIn == 0
          && domain.base() != Long.MIN_VALUE) {
        assertTrue(merged > 0, what + ": no page came from the columns of several fragments");
      }
      final int latest = fixture.mostRecentRevision(RESOURCE);
      for (int trial = 0; trial < 2; trial++) {
        final int revision = 1 + random.nextInt(latest);
        final long lo = bound(random, domain);
        final long hi = bound(random, domain);
        assertRoutesAgree(fixture, revision, lo, hi, random, what);
      }
    } finally {
      fixture.drop();
    }
  }

  /** @return the pages the column route merged from fragments */
  private static long assertRoutesAgree(final QryFixture fixture, final int revision, final long lo, final long hi,
      final Random random, final String what) throws Exception {
    final int threads = 1 + random.nextInt(3);
    final String src = fixture.srcAt(RESOURCE, revision);
    final String filter =
        "$r.x " + LOWER[random.nextInt(2)] + ' ' + lo + " and $r.x " + UPPER[random.nextInt(2)] + ' ' + hi;
    long merged = 0L;
    for (final String function : FUNCTIONS) {
      final String query = query(function, src, filter);
      final Outcome records = cold(fixture, RESOURCE, revision, query, threads, false).outcome();
      assertEquals(fixture.interpreter(query).value(), records.value(), what + " record route: " + query);
      final Run columns = cold(fixture, RESOURCE, revision, query, threads, true);
      assertEquals(records, columns.outcome(), what + " column route: " + query);
      merged += columns.pages().merged();
    }
    final Outcome counted = fixture.interpreter(query("count", src, "$r.x ge " + lo + " and $r.x le " + hi));
    assertEquals(counted, coldCount(fixture, RESOURCE, revision, lo, hi, threads, true).outcome(),
        what + " count [" + lo + ", " + hi + "] in revision " + revision);
    return merged;
  }
}
