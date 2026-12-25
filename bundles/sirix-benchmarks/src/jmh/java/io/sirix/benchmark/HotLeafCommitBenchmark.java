package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * One commit that inserts {@link #changes} orders into the order log of {@code HotLeafStores}, with
 * its value, path, name, valid-time and projection indexes. A process adds commits to the store it
 * is given, so the kit gives each process its own copy. The bulk load is the generator itself,
 * which the kit times as a process.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 20)
@Measurement(iterations = 20)
public class HotLeafCommitBenchmark {

  /** The database directory, a copy that this process may change. */
  private static final Path DATABASE = Path.of(System.getProperty("sirix.hotLeaf.db", "missing"));
  private static final String[] STATUS = {"open", "paid", "shipped", "returned", "cancelled"};

  @Param({"1", "200"})
  public int changes;
  private final SplittableRandom random = new SplittableRandom(20261225L);
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx wtx;
  private long orders;
  private int next = 10_000_000;

  @Setup
  public void setup() {
    if (!Databases.existsDatabase(DATABASE)) {
      throw new IllegalStateException("No database " + new DatabaseConfiguration(DATABASE).getDatabaseName());
    }
    database = Databases.openJsonDatabase(DATABASE);
    session = database.beginResourceSession(HotLeafStoreWork.RESOURCE);
    wtx = session.beginNodeTrx();
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    orders = wtx.getNodeKey();
  }

  @Benchmark
  public int commit() {
    for (int i = 0; i < changes; i++) {
      wtx.moveTo(orders);
      wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(order()), JsonNodeTrx.Commit.NO);
    }
    wtx.commit();
    return wtx.getRevisionNumber();
  }

  private String order() {
    final int id = next++;
    final String day = "2026-02-" + (10 + random.nextInt(18)) + "T" + (10 + random.nextInt(14)) + ":"
        + (10 + random.nextInt(50)) + ":" + (10 + random.nextInt(50));
    return "{\"id\":" + id + ",\"customer\":" + random.nextInt(20_000) + ",\"status\":\""
        + STATUS[random.nextInt(STATUS.length)] + "\",\"url\":\"https://shop.example/item/" + random.nextInt(50_000)
        + "/detail\",\"amount\":" + random.nextInt(1_000_000) / 100.0 + ",\"at\":\"" + day + "Z\",\"vf\":\"" + day
        + "Z\",\"vt\":\"2026-03-" + (10 + random.nextInt(20)) + "T12:00:00Z\"}";
  }

  @TearDown
  public void tearDown() {
    wtx.close();
    session.close();
    database.close();
  }
}
