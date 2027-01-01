/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.access.Databases;
import io.sirix.budget.WorkCapture;
import io.sirix.budget.WorkCounter;
import io.sirix.budget.WorkReport;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.page.SlottedPages;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-208's rule 7 in counted work: deciding every value as the interpreter does costs a query that
 * the route answers no page, and a page is still left out by its text summary where its values
 * allow it.
 */
@Isolated
@SlottedPages("the columns and the summary of texts, by which a page is decided or left out without its records")
@Verifies("QRY-208")
final class WhereConditionWorkBudgetTest {

  private static final String RES = "where.jn";
  private static final int RECORDS = 8_000;

  /** One record is on a page of its own among these, far from the first and the last page. */
  private static final int ODD_RECORD = 4_321;

  private static final WorkCounter LEFT_OUT = WorkCounter.alwaysOn("where.pagesLeftOut",
      "one page left out by the summary of its texts", SirixVectorizedExecutor::regionSketchSkips);
  private static final WorkCounter BY_COLUMN = WorkCounter.alwaysOn("where.pagesByColumn",
      "one page decided from its columns without its records", SirixVectorizedExecutor::regionOnlyPagesServed);
  private static final WorkCounter BY_RECORD = WorkCounter.alwaysOn("where.pagesByRecord",
      "one page whose columns could not decide, so its records were read",
      () -> SirixVectorizedExecutor.regionOnlyPageFallbacks() + SirixVectorizedExecutor.regionOnlyPagesUnavailable());

  private QryFixture fixture;

  @AfterEach
  void drop() {
    if (fixture != null) {
      fixture.drop();
    }
  }

  /** @return how many pages the records are on */
  private long store(final String oddText) throws Exception {
    fixture = new QryFixture(Files.createTempDirectory("sirix-where-budget-"), "where-budget", VersioningType.FULL,
        StorageType.FILE_CHANNEL, true, false);
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? "{\"n\":"
          : ",{\"n\":")
          .append(i)
          .append(",\"t\":")
          .append(i == ODD_RECORD
              ? oddText
              : i % 5 == 0
                  ? "null"
                  : "\"t" + i % 40 + "\"");
      if (i % 3 != 0) {
        json.append(",\"some\":").append(i % 10);
      }
      json.append('}');
    }
    fixture.store(RES, json.append(']').toString());
    return (fixture.maxNodeKey(RES) >> 10) + 1;
  }

  /** One store that stays open, so that what a revision has proven is there for the next query. */
  private final class OpenStore implements AutoCloseable {

    private final BasicJsonDBStore store = fixture.newStore();
    private final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
    private final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);

    /** The work of {@code query} on cold pages, whose answer has to be the interpreter's. */
    WorkReport work(final String query) throws Exception {
      final List<String> expected = QryRows.interpreter(fixture, query);
      Databases.clearGlobalCaches();
      return WorkCapture.of(LEFT_OUT, BY_COLUMN, BY_RECORD)
                        .run(() -> assertEquals(expected, QryRows.rows(chain, context, query), query));
    }

    @Override
    public void close() {
      chain.close();
      context.close();
      store.close();
    }
  }

  private String count(final String condition) {
    return "count(for $r in " + fixture.src(RES) + " where " + condition + " return $r)";
  }

  /** Nulls are decided by the rule for null, so they do not keep a page. */
  @Test
  void everyPageOfTextsAndNullsIsLeftOut() throws Exception {
    final long pages = store("\"t1\"");
    try (OpenStore open = new OpenStore()) {
      final WorkReport work = open.work(count("$r.t eq 'absent'"));

      work.assertExactly(LEFT_OUT, pages, "nulls that keep a page from being left out");
      work.assertZero(BY_RECORD, "reading records for nulls");
    }
  }

  /** One number costs the look at its own page and no other one, and then the query is refused. */
  @Test
  void aPageWithAnotherTypeIsTheOnlyOneRead() throws Exception {
    final long pages = store("7");
    try (OpenStore open = new OpenStore()) {
      final String query = count("$r.t eq 'absent'");
      assertEquals(List.of("error err:XPTY0004"), QryRows.interpreter(fixture, query), "control");
      final WorkReport work = open.work(query);

      work.assertAtMost(LEFT_OUT, pages - 1, "leaving out the page with the number");
      work.assertExactly(BY_RECORD, 1, "one number that costs more than its page");
    }
  }

  /**
   * A condition that the interpreter evaluates on records the scan does not visit is counted once in
   * a revision, from the columns; the next query with it finds the count.
   */
  @Test
  void aConditionIsProvenOnceForARevision() throws Exception {
    final long pages = store("\"t1\"");
    try (OpenStore open = new OpenStore()) {
      // Every match has "some", so the scan goes by it; the records without it have an "n" to compare.
      final String first =
          "sum(for $r in " + fixture.src(RES) + " where ($r.some eq 4 or ($r.n lt 3000 and $r.some eq 5)) return $r.n)";
      final String second =
          "sum(for $r in " + fixture.src(RES) + " where ($r.some eq 7 or ($r.n lt 3000 and $r.some eq 8)) return $r.n)";

      final WorkReport proven = open.work(first);
      proven.assertAtMost(BY_COLUMN, pages, "proving a condition more than once");
      proven.assertAtLeast(BY_COLUMN, 1, "nothing: the condition has to be proven, as records lack the scanned field");
      proven.assertZero(BY_RECORD, "reading records to prove a condition");

      final WorkReport known = open.work(second);
      known.assertZero(BY_COLUMN, "proving again what the revision has proven");
      known.assertZero(BY_RECORD, "reading records for what the revision has proven");
    }
  }
}
