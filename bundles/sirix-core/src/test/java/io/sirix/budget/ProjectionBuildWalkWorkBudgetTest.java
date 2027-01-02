package io.sirix.budget;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.projection.ProjectionIndexBuilder;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.util.List;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A projection build reads the way to the record arrays and the records, not the rest of the
 * document.
 */
@Verifies("TXN-914")
class ProjectionBuildWalkWorkBudgetTest {

  @TempDir
  java.nio.file.Path directory;

  @ParameterizedTest
  @CsvSource({"/records/[],2", "/outer/[]/records/[],2", "//records/[],4", "/absent/[],0", "/text/[],0"})
  void theCursorMovesDoNotDependOnWhatLiesBesideTheRecords(final String recordPath, final int rows) throws Exception {
    final long few = moves(recordPath, rows, 1);
    final long many = moves(recordPath, rows, 2_000);
    assertEquals(few, many, recordPath);
  }

  /**
   * The rows of an array that is the root are numbered in their order. A look at the neighbours of a
   * record would read each record a second time before the first row is written.
   */
  @ParameterizedTest
  @CsvSource({"'/[]', '[%s]', 0", "'/a/[]', '{\"a\":[%s]}', 1000"})
  void theRowsOfARootArrayAreNumberedWithoutReadingTheDocumentAgain(final String recordPath, final String document,
      final int leastReads) throws Exception {
    final String records =
        IntStream.range(0, 1_000).mapToObj(i -> "{\"v\":" + i + "}").collect(Collectors.joining(","));
    final var database = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder("resource").buildPathSummary(true).build());
      try (final var session = opened.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.formatted(records)),
            JsonNodeTrx.Commit.NO);
        final long[] reads = new long[1];
        ProjectionIndexBuilder.buildAndPersist(definition(recordPath), writer.getPathSummary(), writer,
            counting(StorageEngineWriter.class, writer.getStorageEngineWriter(),
                (method, arguments) -> method.equals("getRecord") && arguments[1] == IndexType.DOCUMENT, reads));
        if (leastReads == 0) {
          assertEquals(0, reads[0], recordPath);
        } else {
          assertTrue(reads[0] >= leastReads, "the count must see the reads of the general way: " + reads[0]);
        }
        writer.rollback();
      }
    }
  }

  private static IndexDef definition(final String recordPath) {
    return IndexDefs.createProjectionIdxDef(Path.parse(recordPath, PathParser.Type.JSON),
        List.of(Path.parse(recordPath + "/v", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
  }

  private long moves(final String recordPath, final int rows, final int beside) throws Exception {
    final String other =
        IntStream.range(0, beside).mapToObj(i -> "{\"k\":[" + i + "]}").collect(Collectors.joining(",", "[", "]"));
    final String records = "\"records\":[{\"v\":1},{\"v\":2}]";
    final String document = "{\"before\":" + other + "," + records + ",\"text\":\"t\",\"outer\":[{\"other\":" + other
        + "," + records + "}],\"after\":" + other + "}";
    final IndexDef definition = definition(recordPath);
    final var database = Files.createTempDirectory(directory, "walk").resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    final long[] moves = new long[1];
    final int[] found = new int[1];
    try (final var opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder("resource").buildPathSummary(true).build());
      try (final var session = opened.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        writer.commit();
        try (final var reader = session.beginNodeReadOnlyTrx(); final var summary = session.openPathSummary()) {
          new ProjectionIndexBuilder(definition, summary,
              leaf -> found[0] += ProjectionIndexRowGroupPage.deserialize(leaf).getRowCount()).build(
                  counting(JsonNodeReadOnlyTrx.class, reader, (method, arguments) -> method.startsWith("moveTo"),
                      moves));
        }
      }
    }
    assertEquals(rows, found[0], recordPath);
    return moves[0];
  }

  /** The target, with a count of the calls that {@code counted} selects by name and arguments. */
  private static <T> T counting(final Class<T> type, final T target, final BiPredicate<String, Object[]> counted,
      final long[] calls) {
    return type.cast(
        Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) -> {
          if (counted.test(method.getName(), arguments)) {
            calls[0]++;
          }
          try {
            return method.invoke(target, arguments);
          } catch (final InvocationTargetException failed) {
            throw failed.getCause();
          }
        }));
  }
}
