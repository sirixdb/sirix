package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Opens the revisions of a long history one after the other and reads one value of each, over and
 * over. The parent pages of all these revisions together are what the page cache has to hold
 * (MEM-303): with {@code -Xmx2g} the default history fits into its byte budget, with
 * {@code -Xmx512m} it does not and parent pages are read again.
 *
 * <pre>
 * java -jar sirix-benchmarks-jmh.jar RevisionHistoryReadBenchmark -jvmArgsAppend -Xmx512m
 * </pre>
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1,
    jvmArgs = {"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "--enable-preview", "-Xmx2g"})
public class RevisionHistoryReadBenchmark {

  private static final String RESOURCE = "history";

  /** The restore window: how many fragments a record page may consist of. */
  @Param({"3"})
  public int window;

  /** Record pages of the resource, each a reference in the last trie level of every revision. */
  @Param({"1024"})
  public int recordPages;

  /** Revisions that are read in turn, each changing one record page. */
  @Param({"600"})
  public int revisions;

  private Path directory;
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private int firstRevision;
  private int next;

  @Setup(Level.Trial)
  public void setup() throws Exception {
    directory = Files.createTempDirectory("sirix-jmh-history");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    database = Databases.openJsonDatabase(directory);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                 .maxNumberOfRevisionsToRestore(window)
                                                 .hashType(HashType.NONE)
                                                 .buildPathSummary(false)
                                                 .storeDiffs(false)
                                                 .build());
    session = database.beginResourceSession(RESOURCE);
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(numbers()));
      for (int i = 0; i < window; i++) { // every record page gets its full number of fragments
        for (int page = 0; page < recordPages; page++) {
          wtx.moveTo(nodeOn(page));
          wtx.setNumberValue(-1 - i);
        }
        wtx.commit();
      }
      for (int i = 0; i < revisions; i++) {
        wtx.moveTo(nodeOn(i % recordPages));
        wtx.setNumberValue(i);
        wtx.commit();
      }
    }
    firstRevision = session.getMostRecentRevisionNumber() - revisions + 1;
  }

  /** The value the revision committed, so that a wrong read does not pass as a fast one. */
  @Benchmark
  public int readNextRevision() {
    final int i = next;
    next = i + 1 == revisions
        ? 0
        : i + 1;
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(firstRevision + i)) {
      if (!rtx.moveTo(nodeOn(i % recordPages)) || rtx.getNumberValue().intValue() != i) {
        throw new IllegalStateException("revision " + (firstRevision + i) + " does not hold the value it committed");
      }
      return i;
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    session.close();
    database.close();
    SirixFiles.recursiveRemove(directory);
  }

  private long nodeOn(final int page) {
    return ((long) page << Constants.NDP_NODE_COUNT_EXPONENT) + Constants.NDP_NODE_COUNT / 2;
  }

  /** One array whose numbers fill the record pages, up to a few slots of the last one. */
  private String numbers() {
    final int count = recordPages * Constants.NDP_NODE_COUNT - 16;
    final StringBuilder json = new StringBuilder(2 * count + 2).append("[0");
    for (int i = 1; i < count; i++) {
      json.append(",0");
    }
    return json.append(']').toString();
  }
}
