/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static io.sirix.query.scan.FilteredNumberAggregates.FUNCTIONS;
import static io.sirix.query.scan.FilteredNumberAggregates.cold;
import static io.sirix.query.scan.FilteredNumberAggregates.query;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.query.scan.FilteredNumberAggregates.Run;
import io.sirix.query.scan.QryFixture.Outcome;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The filtered aggregate over pages stored in several fragments, under every versioning type and in
 * every revision: a value a newer revision replaced or deleted contributes to that revision no
 * more, and still to the older ones.
 */
@Isolated
@Verifies("QRY-902")
@Verifies("QRY-903")
final class FilteredNumberAggregateVersioningTest {

  private static final String RESOURCE = "r";
  private static final int RECORDS = 2_500;
  private static final String[] FILTERS = {"$r.x ge -100 and $r.x le 250", "$r.x eq 9000", "$r.x lt 0", "$r.x ge -600"};

  @TempDir
  Path dir;

  private QryFixture fixture;

  @AfterEach
  void dropFixture() {
    fixture.drop();
  }

  private void store(final VersioningType versioning) throws Exception {
    fixture = new QryFixture(dir, "db", versioning, null, true);
    final Random random = new Random(29);
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"id\":").append(i).append(",\"x\":").append(random.nextInt(1000) - 500).append('}');
    }
    fixture.store(RESOURCE, json.append(']').toString());
  }

  private String records() {
    return "for $r in " + fixture.src(RESOURCE);
  }

  /**
   * Every query on {@code revision}, and the pages the column route merged or declined over all of
   * them.
   */
  private long[] assertRevisionAgrees(final int revision) throws Exception {
    long merged = 0L;
    long declined = 0L;
    long served = 0L;
    for (final String filter : FILTERS) {
      for (final String function : FUNCTIONS) {
        final String query = query(function, fixture.srcAt(RESOURCE, revision), filter);
        final Outcome expected = fixture.interpreter(query);
        final Outcome records = cold(fixture, RESOURCE, revision, query, 2, false).outcome();
        assertEquals(expected.value(), records.value(), "record route: " + query);
        final Run columns = cold(fixture, RESOURCE, revision, query, 2, true);
        assertEquals(records, columns.outcome(), "column route: " + query);
        merged += columns.pages().merged();
        declined += columns.pages().declined();
        served += columns.pages().served();
      }
    }
    assertTrue(served > 0, "revision " + revision + ": no page came from its columns");
    return new long[] {merged, declined};
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void updatesDeletesAndInsertsAreSeenInTheirRevision(final VersioningType versioning) throws Exception {
    store(versioning);
    fixture.update(records() + " where $r.id lt 300 return replace json value of $r.x with 9000");
    fixture.update(records() + " where $r.id ge 200 and $r.id lt 500 return delete json $r.x");
    fixture.update("for $i in (1 to 40) return delete json jn:doc('db','" + RESOURCE + "')[600]");
    fixture.update(
        "for $i in (1 to 40) return insert json {\"id\": 5000, \"x\": $i} into jn:doc('db','" + RESOURCE + "')");
    assertEquals(5, fixture.mostRecentRevision(RESOURCE), "fixture: one revision per update");
    long merged = 0L;
    for (int revision = 1; revision <= 5; revision++) {
      final long[] pages = assertRevisionAgrees(revision);
      merged += pages[0];
      // Deleting records rewrites their neighbours without a field name on the page's fragment;
      // such a fragment proves nothing about the names it stores, and its one page falls back.
      final long unproven = revision < 4 || versioning == VersioningType.FULL
          ? 0L
          : (long) FILTERS.length * FUNCTIONS.size();
      assertEquals(unproven, pages[1], versioning + " revision " + revision + ": pages that fell back");
    }
    assertEquals(versioning != VersioningType.FULL, merged > 0, versioning + ": merged pages " + merged);
  }

  /** The fraction hides in the newer fragment, the integers in the older one, and the reverse. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aFractionInAnyFragmentSendsThePageToItsRecords(final VersioningType versioning) throws Exception {
    store(versioning);
    fixture.update(records() + " where $r.id ge 40 and $r.id lt 50 return replace json value of $r.x with 120.5");
    fixture.update(records() + " where $r.id ge 45 and $r.id lt 50 return replace json value of $r.x with 121");
    for (int revision = 2; revision <= 3; revision++) {
      assertTrue(assertRevisionAgrees(revision)[1] > 0, versioning + ": the page holds fractions");
    }
    assertRevisionAgrees(1);
  }

  /** A newer fragment without the field at all still hides the older values it deleted. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void deletingTheFieldOfEveryRecordLeavesNothing(final VersioningType versioning) throws Exception {
    store(versioning);
    fixture.update(records() + " return delete json $r.x");
    assertEquals(Outcome.integer(0L),
        cold(fixture, RESOURCE, 2, query("sum", fixture.srcAt(RESOURCE, 2), "$r.x ge -600"), 1, true).outcome());
    assertRevisionAgrees(1);
  }

  /** Every page of a worker is merged on its own: nothing of one page reaches the next. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  void aWorkerMergesManyPages(final VersioningType versioning) throws Exception {
    store(versioning);
    fixture.update(records() + " where $r.id mod 50 = 0 return replace json value of $r.x with 9000");
    final long pages = fixture.maxNodeKey(RESOURCE) / 1024 + 1;
    for (final String filter : FILTERS) {
      for (final String function : FUNCTIONS) {
        final String query = query(function, fixture.src(RESOURCE), filter);
        final Run columns = cold(fixture, RESOURCE, -1, query, 1, true);
        assertEquals(fixture.interpreter(query), columns.outcome(), query);
        // Opening the document reads its first page, which is merged by then and served from the cache.
        assertEquals(pages, columns.pages().served(), query);
        assertEquals(pages - 1L, columns.pages().merged(), query);
      }
    }
  }

  /**
   * One fragment without a complete number column sends its page to the records, and only its page.
   */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  void aFractionInOneFragmentSendsOnlyItsPageToTheRecords(final VersioningType versioning) throws Exception {
    store(versioning);
    fixture.update(records() + " where $r.id mod 50 = 0 return replace json value of $r.x with 9000");
    fixture.update(records() + " where $r.id eq 1000 return replace json value of $r.x with 120.5");
    fixture.update(records() + " where $r.id eq 1001 return replace json value of $r.x with 121");
    final long pages = fixture.maxNodeKey(RESOURCE) / 1024 + 1;
    for (int revision = 3; revision <= 4; revision++) {
      for (final String function : FUNCTIONS) {
        final String query = query(function, fixture.srcAt(RESOURCE, revision), "$r.x ge -100 and $r.x le 250");
        final Run columns = cold(fixture, RESOURCE, revision, query, 1, true);
        assertEquals(fixture.interpreter(query).value(), columns.outcome().value(), query);
        assertEquals(1L, columns.pages().declined(), query);
        assertEquals(pages - 1L, columns.pages().served(), query);
      }
    }
  }
}
