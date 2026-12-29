/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.google.gson.stream.JsonReader;
import com.sun.management.ThreadMXBean;
import io.brackit.query.Query;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.util.io.IOUtils;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.index.pageskip.PageSkipRegistry;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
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

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Whole queries that filter and aggregate one number field without a projection index (QRY-903 to
 * QRY-907), beside the two neighbours that must not get slower: the unfiltered sum and the filtered
 * count. It uses nothing a build without that route lacks, so {@code filtered-aggregate-kit.sh}
 * runs the same source against both arms.
 *
 * <p>
 * Every invocation has an executor of its own, because an executor remembers its answers. The
 * {@code warm} state keeps the pages cached, {@code cold} drops them. Each answer is compared with
 * a plain loop over the values before anything is measured.
 *
 * <p>
 * {@code java -cp <jar> io.sirix.benchmark.FilteredNumberAggregateBenchmark <records>} counts
 * instead of timing: bytes allocated and storage reads per query, tab-separated, one worker.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
@State(Scope.Benchmark)
public class FilteredNumberAggregateBenchmark {

  private static final String DATABASE = "filtered-aggregate";
  private static final String RESOURCE = "records";
  private static final String SOURCE = "jn:doc('" + DATABASE + "','" + RESOURCE + "')[]";
  /**
   * Largest value of a column, exclusive: ten bits a value, or the verbatim longs of a wide column.
   */
  private static final long SMALL_LIMIT = 1_000L;
  private static final long WIDE_LIMIT = 1L << 62;

  private static final List<String> QUERIES =
      List.of("sum0", "sum1", "sum50", "sum100", "avg50", "min50", "max50", "count50", "sumAll");

  @Param({"1000000"})
  public int records;

  /** {@code small}: 0 to 998, packed. {@code wide}: 62 bits, stored as verbatim longs. */
  @Param({"small", "wide"})
  public String values;

  /** The function and the share of the values, in per cent, that its filter selects. */
  @Param({"sum0", "sum1", "sum50", "sum100", "min50", "count50", "sumAll"})
  public String query;

  @Param({"warm", "cold"})
  public String state;

  /** Workers of the executor; 0 takes the product's default. */
  @Param({"1"})
  public int threads;

  private Path directory;
  private BasicJsonDBStore store;
  private SirixQueryContext context;
  private SirixCompileChain chain;
  private JsonResourceSession session;
  private BufferManager buffers;
  private String resourceKey;
  private int revision;
  private SirixVectorizedExecutor executor;
  private long[] column;
  private String text;

  @Setup(Level.Trial)
  public void open() throws Exception {
    BenchLogging.silenceRootLogger();
    column = column(values, records);
    directory = Files.createTempDirectory("sirix-filtered-aggregate");
    store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
    context = SirixQueryContext.createWithJsonStore(store);
    chain = SirixCompileChain.createWithJsonStore(store);
    final Path json = directory.resolve("records.json");
    writeRecords(json);
    try (Reader source = Files.newBufferedReader(json); JsonReader reader = new JsonReader(source)) {
      store.create(DATABASE, RESOURCE, reader);
    }
    Files.delete(json);
    session = store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
    revision = session.getMostRecentRevisionNumber();
    resourceKey = session.getResourceConfig().getResource().toString();
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      buffers = reader.getStorageEngineReader().getBufferManager();
    }
    for (final String checked : QUERIES) {
      renewExecutor();
      final String answer = run(text(checked));
      final BigDecimal expected = expected(checked);
      if (new BigDecimal(answer).round(MathContext.DECIMAL64).compareTo(expected.round(MathContext.DECIMAL64)) != 0) {
        throw new IllegalStateException(checked + " over " + values + " answers " + answer + ", not " + expected);
      }
    }
    if (query != null) {
      text = text(query);
    }
  }

  /**
   * Values are even, so that an odd one between them selects nothing although the bounds allow it.
   */
  private static long[] column(final String values, final int records) {
    final Random random = new Random(1685L);
    final long[] column = new long[records];
    for (int i = 0; i < records; i++) {
      column[i] = switch (values) {
        case "small" -> 2L * random.nextLong(SMALL_LIMIT / 2L);
        case "wide" -> 2L * random.nextLong(WIDE_LIMIT / 2L);
        default -> throw new IllegalArgumentException("values: " + values);
      };
    }
    return column;
  }

  private void writeRecords(final Path json) throws IOException {
    try (Writer out = Files.newBufferedWriter(json)) {
      out.write('[');
      for (int i = 0; i < column.length; i++) {
        out.write((i == 0
            ? ""
            : ",") + "{\"id\":" + i + ",\"name\":\"n" + i % 100 + "\",\"x\":" + column[i] + "}");
      }
      out.write(']');
    }
  }

  private long limit() {
    return "small".equals(values)
        ? SMALL_LIMIT
        : WIDE_LIMIT;
  }

  private static int share(final String name) {
    return Integer.parseInt(name.substring(name.replaceAll("[0-9]+$", "").length()));
  }

  /** The filter's interval, inclusive. */
  private long[] interval(final String name) {
    final int share = share(name);
    if (share == 0) {
      return new long[] {limit() / 2L + 1L, limit() / 2L + 1L};
    }
    return new long[] {0L, limit() / 100L * share + (share == 100
        ? limit() % 100L
        : -1L)};
  }

  private String text(final String name) {
    if ("sumAll".equals(name)) {
      return "sum(for $r in " + SOURCE + " return $r.x)";
    }
    final long[] interval = interval(name);
    final String function = name.replaceAll("[0-9]+$", "");
    return function + "(for $r in " + SOURCE + " where $r.x ge " + interval[0] + " and $r.x le " + interval[1]
        + " return $r" + ("count".equals(function)
            ? ")"
            : ".x)");
  }

  private BigDecimal expected(final String name) {
    final long[] interval = "sumAll".equals(name)
        ? new long[] {Long.MIN_VALUE, Long.MAX_VALUE}
        : interval(name);
    BigInteger sum = BigInteger.ZERO;
    long count = 0L;
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (final long value : column) {
      if (value >= interval[0] && value <= interval[1]) {
        sum = sum.add(BigInteger.valueOf(value));
        count++;
        min = Math.min(min, value);
        max = Math.max(max, value);
      }
    }
    return switch (name.replaceAll("[0-9]+$", "")) {
      case "count" -> BigDecimal.valueOf(count);
      case "min" -> BigDecimal.valueOf(min);
      case "max" -> BigDecimal.valueOf(max);
      case "avg" -> new BigDecimal(sum).divide(BigDecimal.valueOf(count), MathContext.DECIMAL128);
      default -> new BigDecimal(sum);
    };
  }

  private void renewExecutor() {
    closeExecutor();
    session.closeSharedReadOnlyTrxs(revision);
    executor = threads == 0
        ? new SirixVectorizedExecutor(session, revision)
        : new SirixVectorizedExecutor(session, revision, threads);
    SequentialPipelineStrategy.setVectorizedExecutor(executor);
  }

  private void closeExecutor() {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    if (executor != null) {
      executor.close();
      executor = null;
    }
  }

  @Setup(Level.Invocation)
  public void prepare() {
    renewExecutor();
    if ("cold".equals(state)) {
      PageSkipRegistry.uninstall(resourceKey);
      buffers.clearAllCaches();
    }
  }

  private String run(final String body) {
    final var buffer = IOUtils.createBuffer();
    try (var serializer = new StringSerializer(buffer)) {
      serializer.serialize(new Query(chain, body).execute(context));
    }
    return buffer.toString().trim();
  }

  @Benchmark
  public String aggregate() {
    return run(text);
  }

  @TearDown(Level.Trial)
  public void close() {
    closeExecutor();
    session.close();
    chain.close();
    context.close();
    store.close();
    Databases.removeDatabase(directory.resolve(DATABASE));
    directory.toFile().delete();
  }

  /** Allocation and storage reads of one query, each the median of {@code repeats} runs. */
  private void count(final int warmup, final int repeats) throws IOException {
    final ThreadMXBean threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    for (final String counted : QUERIES) {
      text = text(counted);
      for (final String temperature : List.of("warm", "cold")) {
        state = "cold";
        prepare(); // no query profits from the pages another one left
        state = temperature;
        for (int i = 0; i < warmup; i++) {
          prepare();
          aggregate();
        }
        final long[] bytes = new long[repeats];
        final long[] reads = new long[repeats];
        final long[] readBytes = new long[repeats];
        for (int i = 0; i < repeats; i++) {
          prepare();
          final long[] idle = storageReads();
          final long[] io = storageReads();
          final long before = threadBean.getTotalThreadAllocatedBytes();
          aggregate();
          bytes[i] = threadBean.getTotalThreadAllocatedBytes() - before;
          final long[] after = storageReads();
          // Reading the figures costs reads itself: as many as between the two samples before the query.
          reads[i] = after[0] - io[0] - (io[0] - idle[0]);
          readBytes[i] = Math.max(0L, after[1] - io[1] - (io[1] - idle[1]));
        }
        System.out.println(String.join("\t", Integer.toString(records), values, counted, temperature,
            Long.toString(median(bytes)), Long.toString(median(reads)), Long.toString(median(readBytes))));
      }
    }
  }

  private static long median(final long[] samples) {
    Arrays.sort(samples);
    return samples[samples.length / 2];
  }

  /** Read calls and bytes of this process so far. */
  private static long[] storageReads() throws IOException {
    final long[] result = new long[2];
    for (final String line : Files.readAllLines(Path.of("/proc/self/io"))) {
      if (line.startsWith("syscr: ")) {
        result[0] = Long.parseLong(line.substring(7));
      } else if (line.startsWith("rchar: ")) {
        result[1] = Long.parseLong(line.substring(7));
      }
    }
    return result;
  }

  public static void main(final String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: FilteredNumberAggregateBenchmark <records>");
    }
    for (final String kind : List.of("small", "wide")) {
      final FilteredNumberAggregateBenchmark counting = new FilteredNumberAggregateBenchmark();
      counting.records = Integer.parseInt(args[0]);
      counting.values = kind;
      counting.threads = 1;
      counting.open();
      try {
        counting.count(Integer.getInteger("count.warmup", 200), Integer.getInteger("count.repeats", 9));
      } finally {
        counting.close();
      }
    }
  }
}
