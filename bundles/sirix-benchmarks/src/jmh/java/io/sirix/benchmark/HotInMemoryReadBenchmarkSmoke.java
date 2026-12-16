package io.sirix.benchmark;

import java.io.UncheckedIOException;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Collection;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class HotInMemoryReadBenchmarkSmoke {
  private HotInMemoryReadBenchmarkSmoke() {}

  public static void main(final String[] args) throws Exception {
    final Path corpus = Files.createTempFile("hot-one-title-", ".json");
    final String previousCorpus = System.getProperty("sirix.bench.corpus");
    final Set<Path> existingDatabases = hotDatabaseDirectories();
    try {
      Files.writeString(corpus, "[{\"title\":\"Movie\"}]");
      System.setProperty("sirix.bench.corpus", corpus.toString());
      final Options options = new OptionsBuilder().include(
          "^io.sirix.benchmark.HotInMemoryReadBenchmark\\.(serializeKey|pointGet|pointGetHotKeys|descendToLeaf|lowerBoundSeek|findEntryInLeaf)$")
                                                  .forks(0)
                                                  .warmupIterations(0)
                                                  .measurementIterations(1)
                                                  .measurementTime(TimeValue.milliseconds(10))
                                                  .shouldFailOnError(true)
                                                  .build();
      final Collection<RunResult> results = new Runner(options).run();
      if (results.size() != 6) {
        throw new AssertionError(
            "Expected all six stored-key stages to run on a one-title corpus, got " + results.size());
      }
      assertNoNewDatabases(existingDatabases, "successful smoke trial");

      System.setProperty("sirix.bench.corpus", corpus.resolveSibling("missing-hot-corpus.json").toString());
      final HotInMemoryReadBenchmark failedTrial = new HotInMemoryReadBenchmark();
      try {
        failedTrial.setUp(null);
        throw new AssertionError("Expected setup to fail for a missing corpus");
      } catch (final UncheckedIOException expected) {
        assertNoNewDatabases(existingDatabases, "failed setup");
      }
    } finally {
      if (previousCorpus == null) {
        System.clearProperty("sirix.bench.corpus");
      } else {
        System.setProperty("sirix.bench.corpus", previousCorpus);
      }
      Files.deleteIfExists(corpus);
    }
  }

  private static Set<Path> hotDatabaseDirectories() throws Exception {
    final Path temporaryDirectory = Path.of(System.getProperty("java.io.tmpdir"));
    try (Stream<Path> entries = Files.list(temporaryDirectory)) {
      return entries.filter(path -> path.getFileName().toString().startsWith("hot-inmem-read"))
                    .collect(Collectors.toCollection(HashSet::new));
    }
  }

  private static void assertNoNewDatabases(final Set<Path> existing, final String phase) throws Exception {
    final Set<Path> remaining = hotDatabaseDirectories();
    remaining.removeAll(existing);
    if (!remaining.isEmpty()) {
      throw new AssertionError("Temporary benchmark databases remain after " + phase + ": " + remaining);
    }
  }
}
