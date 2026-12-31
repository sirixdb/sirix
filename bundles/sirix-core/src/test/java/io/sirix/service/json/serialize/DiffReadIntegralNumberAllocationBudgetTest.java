package io.sirix.service.json.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.OutputStream;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309: classifying and emitting an integral number value allocates nothing, for int and long
 * values, as array elements and as object members.
 */
@Isolated
final class DiffReadIntegralNumberAllocationBudgetTest {
  @TempDir
  Path directory;

  @Test
  void integralNumbersAreComparedAndWrittenWithoutAllocation() throws Exception {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      for (final String[] pair : new String[][] {{"[7]", "8"}, {"[9007199254740993]", "9007199254740994"},
          {"{\"m\":7}", "8"}}) {
        final String resource = "r" + pair[0].hashCode();
        database.createResource(ResourceConfiguration.newBuilder(resource).build());
        try (var session = database.beginResourceSession(resource)) {
          final long key;
          try (var writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(pair[0]));
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.moveToFirstChild();
            key = writer.getNodeKey();
            final long next = Long.parseLong(pair[1]);
            writer.setNumberValue(next == (int) next
                ? (Number) (int) next
                : next);
            writer.commit();
          }
          final var target = new Count();
          final var output = new DiffReadJsonWriter(target, false);
          final var values = new DiffReadValues();
          try (var before = session.beginNodeReadOnlyTrx(1); var after = session.beginNodeReadOnlyTrx(2)) {
            assertTrue(before.moveTo(key));
            assertTrue(after.moveTo(key));
            final var kind = before.getKind();
            output.array();
            final var windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
                "diff of integral numbers " + pair[0], 16_384, 3, (operations, plantedObjects) -> {
                  long changed = 0;
                  for (int i = 0; i < operations; i++) {
                    if (values.changed(kind, before, after)) {
                      changed++;
                    }
                    values.number(after, output);
                    if (i < plantedObjects) {
                      ZeroAllocationBudget.plant();
                    }
                  }
                  output.flush();
                  return changed;
                });
            for (final long changed : windows.results()) {
              assertTrue(changed > 0, "every comparison must find the difference");
            }
            assertTrue(target.bytes > 0, "the values must be written");
            assertEquals(2, after.getRevisionNumber());
          }
        }
      }
    }
  }

  private static final class Count extends OutputStream {
    private long bytes;

    @Override
    public void write(final int value) {
      bytes++;
    }

    @Override
    public void write(final byte[] values, final int offset, final int length) {
      bytes += length;
    }
  }
}
