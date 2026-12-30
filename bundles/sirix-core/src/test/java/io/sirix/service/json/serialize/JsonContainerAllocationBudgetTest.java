package io.sirix.service.json.serialize;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.OutputStream;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-206 / REST-224: what the brackets of a member's object or array cost for each node written.
 */
@Isolated
final class JsonContainerAllocationBudgetTest {
  /**
   * What the limiting serializer allocates for one member that holds an empty object or array: the
   * strings of its name. The brackets add nothing. Counted without a top tier, which could remove
   * some.
   */
  private static final long LIMITED_READ_BYTES_PER_MEMBER = 72;

  @TempDir
  Path directory;

  @ParameterizedTest(name = "pretty={0}")
  @ValueSource(booleans = {false, true})
  void containersOfAMemberAreOpenedAndClosedWithoutAllocation(final boolean pretty) throws Exception {
    try (var database = store("db", "{\"a\":{},\"b\":[],\"c\":{\"d\":1}}");
        var session = database.beginResourceSession("r");
        var reader = session.beginNodeReadOnlyTrx()) {
      final var target = new Count();
      final var builder = JsonSerializer.newBuilder(session, target);
      final var serializer = (pretty
          ? builder.prettyPrint()
          : builder).build();
      final var windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "member containers pretty=" + pretty, 16_384, 3, (operations, plantedObjects) -> {
            long moved = 0;
            for (int i = 0; i < operations; i++) {
              for (int key = 2; key <= 4; key++) {
                moved += reader.moveTo(key)
                    ? 1
                    : 0;
                serializer.emitNode(reader);
              }
              serializer.emitEndNode(reader, false);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return moved;
          });
      for (int i = 0; i < windows.results().length; i++) {
        assertEquals(3L * 16_384 * (1 + (i & 1)), windows.results()[i]);
      }
      assertTrue(target.bytes > 0, "the members must be written");
    }
  }

  /**
   * The serializer that applies {@code numberOfNodes} is private to its walk, so whole reads are
   * compared.
   */
  @ParameterizedTest(name = "pretty={0}")
  @ValueSource(booleans = {false, true})
  void aLimitedReadAllocatesTheSameForEachMemberContainer(final boolean pretty) {
    final int members = 512;
    final long less = limitedRead("less", members, pretty);
    final long more = limitedRead("more", 2 * members, pretty);
    // A read allocates a few buffers that depend on the size of the resource, less than a byte a
    // member.
    assertEquals(LIMITED_READ_BYTES_PER_MEMBER, (more - less) / members,
        (more - less) + " bytes for " + members + " more members");
  }

  private long limitedRead(final String name, final int members, final boolean pretty) {
    final var document = new StringBuilder("{\"m0\":{}");
    for (int i = 1; i < members; i++) {
      document.append(",\"m")
              .append(1000 + i)
              .append("\":")
              .append((i & 1) == 0
                  ? "{}"
                  : "[]");
    }
    try (var database = store(name, document.append('}').toString());
        var session = database.beginResourceSession("r")) {
      final ThreadMXBean bean = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      long least = Long.MAX_VALUE;
      for (int round = 0; round < 200; round++) {
        final long before = bean.getThreadAllocatedBytes(thread);
        final var builder = JsonSerializer.newBuilder(session, new Count()).numberOfNodes(1_000_000);
        (pretty
            ? builder.prettyPrint()
            : builder).build().call();
        least = Math.min(least, bean.getThreadAllocatedBytes(thread) - before);
      }
      return least;
    }
  }

  private Database<JsonResourceSession> store(final String name, final String document) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("r").build());
    try (var session = database.beginResourceSession("r"); var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
    }
    return database;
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
