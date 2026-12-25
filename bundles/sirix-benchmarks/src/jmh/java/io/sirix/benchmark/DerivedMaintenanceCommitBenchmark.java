package io.sirix.benchmark;

import ch.qos.logback.classic.Logger;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.utils.SirixFiles;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * A durable commit while the database's derived maintainer publishes the commits before it
 * (TXN-617): the back-to-back load under which the syncs of the two can meet.
 *
 * <p>
 * {@code derived=false} is the same commit without a derived resource, so the difference between
 * the two parameters is what the maintenance costs the commit. One operation changes 200 of 5000
 * rows and commits. The mean is what a paired comparison judges; the syncs themselves are the
 * {@code jdk.FileForce} events of a flight recording.
 *
 * <pre>
 * ./gradlew :sirix-benchmarks:jmh -Pjmh.includes='.*DerivedMaintenanceCommitBenchmark.*'
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
@State(Scope.Thread)
public class DerivedMaintenanceCommitBenchmark {
  private static final String RESOURCE = "records";
  private static final int ROWS = 5_000;
  private static final int CHANGED_ROWS = 200;

  /** Whether the resource declares a temporal aggregate, which a derived resource then maintains. */
  @Param({"true", "false"})
  public boolean derived;

  private java.nio.file.Path databasePath;
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx writer;
  private final long[] numberKeys = new long[ROWS];
  private int nextRow;
  private long number;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).setLevel(ch.qos.logback.classic.Level.WARN);
    databasePath = Files.createTempDirectory("sirix-derived-commit-bench");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    database = Databases.openJsonDatabase(databasePath);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .validTimePaths("lo", "hi")
                                                 .storeDiffs(false)
                                                 .build());
    session = database.beginResourceSession(RESOURCE);
    writer = session.beginNodeTrx();
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(rows()), JsonNodeTrx.Commit.NO);
    final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
        List.of(field("g"), field("n"), field("lo"), field("hi")), List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0,
        IndexDef.DbType.JSON);
    session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(projection), writer);
    if (derived) {
      TemporalAggregateDeclarations.declare(session.getWtxIndexController(writer.getRevisionNumber()), writer, "/[]",
          List.of("g"), List.of("sum(n)"));
    }
    writer.commit();
    locateNumbers();
  }

  private static String rows() {
    final StringBuilder json = new StringBuilder(ROWS * 80).append('[');
    for (int row = 0; row < ROWS; row++) {
      if (row > 0) {
        json.append(',');
      }
      json.append("{\"g\":")
          .append(row % 50)
          .append(",\"n\":")
          .append(row)
          .append(",\"lo\":\"2024-01-01T00:00:00Z\",\"hi\":\"2025-01-01T00:00:00Z\"}");
    }
    return json.append(']').toString();
  }

  private static Path<QNm> field(final String name) {
    return Path.parse("/[]/" + name, PathParser.Type.JSON);
  }

  private void locateNumbers() {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    for (int row = 0; row < ROWS; row++) {
      final long rowKey = writer.getNodeKey();
      writer.moveToFirstChild();
      writer.moveToRightSibling();
      writer.moveToFirstChild();
      numberKeys[row] = writer.getNodeKey();
      writer.moveTo(rowKey);
      writer.moveToRightSibling();
    }
  }

  @Benchmark
  public int changeAndCommit() {
    for (int change = 0; change < CHANGED_ROWS; change++) {
      writer.moveTo(numberKeys[nextRow]);
      nextRow = (nextRow + 1) % ROWS;
      writer.setNumberValue(number++);
    }
    writer.commit();
    return writer.getRevisionNumber();
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    writer.close();
    session.close();
    database.close();
    SirixFiles.recursiveRemove(databasePath);
  }
}
