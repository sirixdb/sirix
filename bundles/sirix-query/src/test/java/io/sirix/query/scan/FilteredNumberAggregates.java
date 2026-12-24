/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.access.Databases;
import io.sirix.query.scan.QryFixture.Outcome;
import java.util.List;

/**
 * The queries of QRY-901 and the two ways an executor answers them, with the pages each one took.
 */
public final class FilteredNumberAggregates {

  /**
   * The functions a query reaches the route with. {@code count} is not among them: the planner leaves
   * {@code count(... return $r.x)} to the generic pipeline, so {@link #coldCount} calls the executor.
   */
  public static final List<String> FUNCTIONS = List.of("sum", "min", "max", "avg");

  private FilteredNumberAggregates() {
    throw new AssertionError("no instances");
  }

  /** What an executor counted while it answered one query. */
  public record Pages(long served, long fromBounds, long merged, long declined) {

    static Pages now() {
      return new Pages(SirixVectorizedExecutor.filteredAggregatePagesServed(),
          SirixVectorizedExecutor.filteredAggregatePagesFromBounds(),
          SirixVectorizedExecutor.filteredAggregatePagesMerged(),
          SirixVectorizedExecutor.filteredAggregatePagesDeclined());
    }

    Pages since(final Pages before) {
      return new Pages(served - before.served, fromBounds - before.fromBounds, merged - before.merged,
          declined - before.declined);
    }
  }

  /** One evaluation: its result and the pages it took. */
  public record Run(Outcome outcome, Pages pages) {
  }

  /** {@code function(for $r in source where filter return $r.x)}. */
  public static String query(final String function, final String source, final String filter) {
    return function + "(for $r in " + source + " where " + filter + " return $r.x)";
  }

  /**
   * One cold evaluation on {@code revision} ({@code -1}: the most recent). A page an earlier query
   * left in the cache is already merged from its fragments, so a warm run never reaches the merge.
   */
  public static Run cold(final QryFixture fixture, final String resource, final int revision, final String query,
      final int threads, final boolean columns) throws Exception {
    Databases.clearGlobalCaches();
    final Pages before = Pages.now();
    final Outcome outcome = fixture.routeWithColumns(resource, revision, query, threads, columns);
    return new Run(outcome, Pages.now().since(before));
  }

  /**
   * {@code count(for $r in SRC where lo <= $r.x <= hi return $r.x)}, asked of the executor directly.
   */
  public static Run coldCount(final QryFixture fixture, final String resource, final int revision, final long lo,
      final long hi, final int threads, final boolean columns) throws Exception {
    Databases.clearGlobalCaches();
    final Pages before = Pages.now();
    final PredicateNode interval = new PredicateNode.And(
        List.of(new PredicateNode.NumCmp("x", "ge", lo), new PredicateNode.NumCmp("x", "le", hi)));
    final Outcome outcome = fixture.aggregateWithColumns(resource, revision, interval, "count", "x", threads, columns);
    return new Run(outcome, Pages.now().since(before));
  }
}
