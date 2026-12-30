/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.Databases;
import io.sirix.index.projection.ProjectionOrderHistory.Layout;
import io.sirix.index.projection.ProjectionOrderHistory.Setup;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-310: over generated histories of batches, moves, deletes and updates at generated places, the
 * rows of every revision are those of a plain list, under short labels, and the relabelled rows
 * stay within 48 for each placed one.
 */
@Verifies("FMT-310")
final class ProjectionOrderLabelPropertyTest {

  private static final long RELABELLED_ROWS_PER_PLACED_ROW = 48L;

  enum Kind {
    /** Insert after one another, so the batch is in document order. */
    INSERT_ASCENDING,
    /** Insert at the same place, so the last one comes first. */
    INSERT_DESCENDING,
    /** Insert alternately before and after the previous one. */
    INSERT_SPLITTING, MOVE, REMOVE, UPDATE
  }

  /**
   * {@code count} changes at {@code place} thousandths of the siblings; {@code target} is where moves
   * end; the batch ends its transaction if {@code commit}.
   */
  record Change(Kind kind, int count, int place, int target, int rows, boolean commit) {
  }

  @Provide
  Arbitrary<Change> changes() {
    // Few distinct places, so that a history returns to them.
    final Arbitrary<Integer> places = Arbitraries.of(0, 0, 0, 1, 333, 500, 501, 999, 1000);
    return Combinators.combine(Arbitraries.of(Kind.class), Arbitraries.of(1, 2, 3, 10, 40, 90), places, places,
        Arbitraries.of(1, 1, 1, 7), Arbitraries.of(true, true, false)).as(Change::new);
  }

  @Property(tries = 25, shrinking = ShrinkingMode.BOUNDED)
  void everyRevisionIsInDocumentOrder(@ForAll final Layout layout, @ForAll final VersioningType versioning,
      @ForAll("epochs") final int epochNodes,
      @ForAll @Size(min = 20, max = 80) final List<@From("changes") Change> changes) throws IOException {
    final Path root = Files.createTempDirectory("sirix-order-history-");
    final Path database = root.resolve("db");
    try (ProjectionOrderHistory history =
        ProjectionOrderHistory.create(database, new Setup(layout, 5, versioning, epochNodes, 1, false))) {
      for (final Change change : changes) {
        apply(history, layout, change);
        if (change.commit()) {
          history.commit();
        }
      }
      history.commit();
      assertTrue(history.relabelledRows() <= RELABELLED_ROWS_PER_PLACED_ROW * history.placedRows(),
          history.relabelledRows() + " relabelled rows for " + history.placedRows() + " placed ones");
      history.assertEveryRevisionAfterReopening();
    } finally {
      Databases.removeDatabase(database);
      Files.delete(root);
    }
  }

  @Provide
  Arbitrary<Integer> epochs() {
    return Arbitraries.of(0, 0, 150, 1000);
  }

  private static void apply(final ProjectionOrderHistory history, final Layout layout, final Change change) {
    final int rows = layout == Layout.CONTAINERS
        ? change.rows()
        : 1;
    final int place = history.size() * change.place() / 1000;
    for (int index = 0; index < change.count(); index++) {
      switch (change.kind()) {
        case INSERT_ASCENDING -> history.insert(place + index, rows);
        case INSERT_DESCENDING -> history.insert(place, rows);
        case INSERT_SPLITTING -> history.insert(place + (index + 1) / 2, rows);
        case MOVE -> {
          final int last = history.size() - 1;
          history.move((last * change.place() / 1000 + index) % (last + 1), last * change.target() / 1000);
        }
        case REMOVE -> {
          if (history.size() > 1) {
            history.remove((history.size() - 1) * change.place() / 1000);
          }
        }
        case UPDATE -> {
          if (layout != Layout.CONTAINERS) {
            history.update((history.size() - 1) * change.place() / 1000);
          }
        }
        default -> throw new AssertionError(change.kind());
      }
    }
  }
}
